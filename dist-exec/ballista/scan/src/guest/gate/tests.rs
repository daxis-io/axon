use std::path::PathBuf;
use std::sync::Arc;

use axon_scan_task::TaskLimitsV2;
use datafusion::prelude::SessionContext;
use object_store::path::Path as ObjectPath;
use object_store::{GetOptions, GetRange, ObjectStore};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::*;
use crate::admission::PlanningBudget;
use crate::{AdmissionRegistry, TableSpec, read_only_sql_options};

struct Server {
    door: Door,
    calls: Arc<Mutex<Vec<String>>>,
    disconnected: Arc<tokio::sync::Notify>,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn serve(reply: impl Fn(&str, usize) -> Option<Vec<u8>> + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let door = Door::Loopback(listener.local_addr().unwrap());
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let disconnected = Arc::new(tokio::sync::Notify::new());
        let closed = disconnected.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut input = Vec::new();
                while !input.ends_with(b"\r\n\r\n") {
                    input.push(socket.read_u8().await.unwrap());
                }
                let input = String::from_utf8(input).unwrap();
                if let Some(length) = input
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                {
                    let length = length.parse::<usize>().unwrap();
                    let mut body = vec![0; length];
                    socket.read_exact(&mut body).await.unwrap();
                }
                let mut call = input.lines().next().unwrap().to_owned();
                for line in input.lines() {
                    if line.starts_with("range:") {
                        call.push(' ');
                        call.push_str(line);
                    }
                }
                let index = {
                    let mut seen = seen.lock().unwrap();
                    seen.push(call);
                    seen.len()
                };
                assert!(input.contains("x-axon-job: job"));
                assert!(input.contains("x-axon-attempt: attempt"));
                assert!(input.contains("x-axon-boot: boot"));
                assert!(!input.contains("x-leaf-shared-secret"));
                if let Some(bytes) = reply(&input, index) {
                    if input.starts_with("POST /v1/bind") {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    if bytes.is_empty() {
                        assert_eq!(socket.read(&mut [0; 1]).await.unwrap(), 0);
                        closed.notify_one();
                    } else {
                        socket.write_all(&bytes).await.unwrap();
                    }
                }
            }
        });
        Self {
            door,
            calls,
            disconnected,
            task,
        }
    }

    fn credentials(&self) -> Credentials {
        Credentials::new(self.door, "job", "attempt", "boot").unwrap()
    }
}

fn response(status: &str, rest: &str, body: &[u8]) -> Vec<u8> {
    let mut bytes = format!(
        "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n{rest}\r\n",
        body.len()
    )
    .into_bytes();
    bytes.extend_from_slice(body);
    bytes
}

fn bound(now: u64, remaining: u64, metadata: usize, scan: usize) -> Vec<u8> {
    response(
        "200 OK",
        "",
        &serde_json::to_vec(&json!({
            "ok": true, "now": now, "deadline": now + remaining,
            "limits": {"metadata": metadata, "scan": scan, "upload": 50},
            "roots": {"fact": "s3://tables/fixture/"}
        }))
        .unwrap(),
    )
}

#[tokio::test]
async fn bind_uses_clock_difference_and_repeats_lost_reply_with_same_boot() {
    for now in [1_766_500_000_000 - 3_600_000, 1_766_500_000_000 + 3_600_000] {
        let server = Server::serve(move |_, index| match index {
            1 => None,
            _ => Some(bound(now, 1_000, 12, 8)),
        })
        .await;
        let before = Instant::now();
        let (gate, roots) = server
            .credentials()
            .bind(before + Duration::from_secs(3))
            .await
            .unwrap();
        let received = Instant::now();
        assert!(gate.deadline >= before + Duration::from_secs(1));
        assert!(gate.deadline <= received + Duration::from_millis(970));
        assert_eq!(roots["fact"], "s3://tables/fixture/");
        assert_eq!(server.calls.lock().unwrap().len(), 2);
        assert_eq!(gate.units.lock().unwrap().metadata, 12);
        assert_eq!(gate.units.lock().unwrap().retries, 2);
        assert_eq!(gate.units.lock().unwrap().primary, 6);
    }
}

#[tokio::test]
async fn bind_accepts_eight_long_url_encoded_roots() {
    let mut roots = BTreeMap::new();
    for i in 0..8 {
        roots.insert(
            format!("table{i}"),
            format!("s3://tables/fixture{i}/{}/", "%C3%A9".repeat(500)),
        );
    }
    let reply = serde_json::to_vec(&json!({
        "ok": true, "now": 100, "deadline": 1000,
        "limits": {"metadata": 512, "scan": 256, "upload": 160},
        "roots": roots
    }))
    .unwrap();
    assert!(reply.len() > 16 << 10);
    let server = Server::serve(move |_, _| Some(response("200 OK", "", &reply))).await;
    let (_, returned) = server
        .credentials()
        .bind(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(returned, roots);
}

fn identity(scan: u64, slice: u32) -> Identity {
    Identity {
        job: "job".into(),
        stage: 0,
        stage_attempt: 0,
        task: 0,
        task_attempt: 0,
        scan,
        slice,
    }
}

#[test]
fn slice_retries_never_consume_another_slices_first_send() {
    let gate = Gate::new(
        Credentials::new(Door::Private, "job", "attempt", "boot").unwrap(),
        Instant::now(),
        Limits {
            metadata: 512,
            scan: 8,
            upload: 160,
        },
    );
    gate.reserve(6).unwrap();
    for slice in 0..5 {
        gate.charge_scan(&identity(1, slice)).unwrap();
    }
    gate.charge_scan(&identity(1, 0)).unwrap();
    gate.charge_scan(&identity(1, 1)).unwrap();
    gate.charge_scan(&identity(1, 5)).unwrap();
    assert_eq!(
        gate.charge_scan(&identity(1, 0)),
        Err("guest_scan_retries_exhausted")
    );
}

#[test]
fn full_budget_enforces_layout_cap_and_four_sends_per_slice() {
    let fresh = || {
        Gate::new(
            Credentials::new(Door::Private, "job", "attempt", "boot").unwrap(),
            Instant::now(),
            Limits {
                metadata: 512,
                scan: 256,
                upload: 160,
            },
        )
    };
    assert_eq!(fresh().reserve(193), Err("guest_scan_slice_count"));
    let gate = fresh();
    gate.reserve(192).unwrap();
    for _ in 0..4 {
        gate.charge_scan(&identity(1, 0)).unwrap();
    }
    assert_eq!(
        gate.charge_scan(&identity(1, 0)),
        Err("guest_scan_retries_exhausted")
    );

    let gate = fresh();
    gate.reserve(192).unwrap();
    for slice in 0..64 {
        let id = identity(1, slice);
        gate.charge_scan(&id).unwrap();
        gate.charge_scan(&id).unwrap();
    }
    for slice in 64..192 {
        gate.charge_scan(&identity(1, slice)).unwrap();
    }
    assert_eq!(
        gate.charge_scan(&identity(1, 191)),
        Err("guest_scan_retries_exhausted")
    );
}

#[tokio::test]
async fn charged_metadata_retries_ranges_and_unit_refusal() {
    let server = Server::serve(|_, index| {
        Some(match index {
            1 => bound(100, 10_000, 3, 256),
            2 => response("502 Bad Gateway", "", b""),
            3 => response(
                "206 Partial Content",
                "content-range: bytes 0-1048575/1048577\r\n",
                &vec![1; 1 << 20],
            ),
            4 => response(
                "206 Partial Content",
                "content-range: bytes 1048576-1048576/1048577\r\n",
                &[2],
            ),
            _ => panic!("unexpected metadata call"),
        })
    })
    .await;
    let (gate, _) = server
        .credentials()
        .bind(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    let gate = Arc::new(gate);
    let store = GateStore::new(gate.clone(), "fixture/".into());
    let key = ObjectPath::from("fixture/part");
    let read = || {
        store.get_opts(
            &key,
            GetOptions {
                range: Some(GetRange::Bounded(0..1_048_577)),
                ..Default::default()
            },
        )
    };
    let (a, b) = tokio::join!(read(), read());
    assert_eq!(
        a.unwrap().bytes().await.unwrap(),
        b.unwrap().bytes().await.unwrap()
    );
    assert_eq!(server.calls.lock().unwrap().len(), 4);
    assert!(
        store
            .get_opts(
                &ObjectPath::from("fixture/other"),
                GetOptions {
                    range: Some(GetRange::Bounded(0..1)),
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(*gate.stopped.borrow(), Some("guest_footer_units"));
    assert_eq!(server.calls.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn two_tables_share_one_metadata_memory_cap() {
    let server = Server::serve(|_, index| {
        Some(match index {
            1 => bound(0, 10_000, 10, 256),
            2 => response(
                "206 Partial Content",
                "content-range: bytes 0-0/1\r\n",
                &[1],
            ),
            _ => panic!("over-cap metadata reached the gate"),
        })
    })
    .await;
    let (gate, _) = server
        .credentials()
        .bind(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    let gate = Arc::new(gate);
    gate.cache.lock().await.leave_capacity(1_000);
    let fact = GateStore::new(gate.clone(), "fixture/".into());
    let dim = GateStore::new(gate.clone(), "dimension/".into());
    let opts = || GetOptions {
        range: Some(GetRange::Bounded(0..1)),
        ..Default::default()
    };
    fact.get_opts(&ObjectPath::from("fixture/file"), opts())
        .await
        .unwrap();
    assert!(
        dim.get_opts(&ObjectPath::from("dimension/file"), opts())
            .await
            .is_err()
    );
    assert_eq!(*gate.stopped.borrow(), Some("guest_metadata_limit"));
    assert_eq!(server.calls.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn log_refusals_are_fixed_before_any_scan() {
    for (status, expected) in [
        ("400 Bad Request", "guest_log_object_limit"),
        ("404 Not Found", "guest_log_units"),
    ] {
        let server = Server::serve(move |_, index| {
            Some(match index {
                1 => bound(0, 10_000, 1, 256),
                2 => response(status, "", b"private canary"),
                _ => panic!("unexpected send"),
            })
        })
        .await;
        let (gate, _) = server
            .credentials()
            .bind(Instant::now() + Duration::from_secs(3))
            .await
            .unwrap();
        let gate = Arc::new(gate);
        let store = GateStore::new(gate.clone(), "fixture/".into());
        for key in [
            "fixture/_delta_log/0+0.json",
            "fixture/_delta_log/other.json",
        ] {
            assert!(
                store
                    .get_opts(&ObjectPath::from(key), GetOptions::default())
                    .await
                    .is_err()
            );
        }
        assert_eq!(*gate.stopped.borrow(), Some(expected));
        let calls = server.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls[1].contains("%2B"));
        assert!(calls.iter().all(|call| !call.contains("scan-stream")));
    }
}

#[tokio::test]
async fn scan_http_classifies_ambiguous_and_charged_busy_then_stops_on_conflict() {
    use crate::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let sends = Arc::new(AtomicUsize::new(0));
    let seen = sends.clone();
    let server = Server::serve(move |request, _| {
        if request.starts_with("POST /v1/scan-stream") {
            return Some(match seen.fetch_add(1, Ordering::Relaxed) {
                0 => response("502 Bad Gateway", "", b""),
                1 => response(
                    "503 Service Unavailable",
                    "x-axon-debited: 1\r\n",
                    br#"{"error":"busy"}"#,
                ),
                2 => response("409 Conflict", "", b"private canary"),
                _ => panic!("unexpected scan"),
            });
        }
        table_request(request)
    })
    .await;
    let (gate, _) = server
        .credentials()
        .bind(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    let gate = Arc::new(gate);
    let plan = plan(Arc::clone(&gate), "SELECT id FROM fact").await;
    let mut scan = None;
    plan.apply(|node| {
        if let Some(node) = node.downcast_ref::<crate::scan::Scan>() {
            scan = Some((
                node.node.plan.tasks[0].clone(),
                node.node.plan.schema.clone(),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    let (task, schema) = scan.unwrap();
    gate.reserve(1).unwrap();
    let runner = HttpScanRunner::through_guest_gate(gate.clone(), |_, _| {});
    for (task_attempt, expected) in [(0, ScanError::Transient), (1, ScanError::Terminal)] {
        let mut task = task.clone();
        task.set_attempt(task_attempt);
        let result = runner
            .scan(
                ScanAttempt {
                    job: "job".into(),
                    stage: 0,
                    stage_attempt: 0,
                    task: 0,
                    task_attempt,
                    scan: 1,
                    slice: 0,
                },
                task,
                schema.clone(),
            )
            .await;
        assert!(matches!(result, Err(error) if error == expected));
    }
    assert_eq!(sends.load(Ordering::Relaxed), 3);
    assert_eq!(*gate.stopped.borrow(), Some("guest_gate_conflict"));
    assert_eq!(gate.units.lock().unwrap().retries, 62);
}

fn table_request(request: &str) -> Option<Vec<u8>> {
    let uri = request
        .lines()
        .next()
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .unwrap();
    if uri == "/v1/bind" {
        return Some(bound(100, 10_000, 100, 256));
    }
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/scan-coordinator/tests/data/multi-rg-dv");
    let (route, query) = uri.split_once('?').unwrap();
    let params: BTreeMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    if route == "/v1/metadata/list" {
        assert_eq!(params["prefix"], "fixture/_delta_log/");
        let mut entries = std::fs::read_dir(base.join("_delta_log"))
            .unwrap()
            .map(|item| {
                let item = item.unwrap();
                json!({"key":format!("fixture/_delta_log/{}", item.file_name().to_string_lossy()),
                "size":item.metadata().unwrap().len(), "uploaded":"2026-01-01T00:00:00Z"})
            })
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry["key"].as_str().unwrap().to_owned());
        return Some(response(
            "200 OK",
            "",
            &serde_json::to_vec(&json!({"objects":entries})).unwrap(),
        ));
    }
    assert_eq!(route, "/v1/metadata/object");
    let rel = params["key"].strip_prefix("fixture/").unwrap();
    let Ok(bytes) = std::fs::read(base.join(rel)) else {
        return Some(response("404 Not Found", "", b""));
    };
    Some(
        match request
            .lines()
            .find_map(|line| line.strip_prefix("range: bytes="))
        {
            Some(range) => {
                let (start, end) = range.split_once('-').unwrap();
                let start = start.parse::<usize>().unwrap();
                let end = end.parse::<usize>().unwrap().min(bytes.len() - 1);
                response(
                    "206 Partial Content",
                    &format!("content-range: bytes {start}-{end}/{}\r\n", bytes.len()),
                    &bytes[start..=end],
                )
            }
            None => response("200 OK", "", &bytes),
        },
    )
}

use crate::guest::GateStore;

async fn plan(gate: Arc<Gate>, sql: &str) -> Arc<dyn datafusion::physical_plan::ExecutionPlan> {
    let registry = Arc::new(AdmissionRegistry::for_host(
        PlanningBudget::new(gate.deadline),
        Some(gate),
    ));
    let provider = registry
        .admit(TableSpec {
            name: "fact".into(),
            root: "s3://tables/fixture/".into(),
            snapshot_version: 1,
            columns: Vec::new(),
            target_task_bytes: SLICE_BYTES,
            limits: TaskLimitsV2 {
                max_buffered_bytes: ROW_GROUP_BYTES,
                max_output_bytes: 1 << 30,
                max_groups: 1024,
                max_distinct_values: 1024,
                deadline_ms: 75_000,
            },
        })
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("fact", provider).unwrap();
    let logical = ctx
        .sql_with_options(sql, read_only_sql_options())
        .await
        .unwrap()
        .into_optimized_plan()
        .unwrap();
    let physical = ctx.state().create_physical_plan(&logical).await.unwrap();
    assert!(registry.plans_built() >= 2);
    physical
}

#[tokio::test]
async fn self_join_and_plain_projection_send_the_same_delta_reads() {
    let mut counts = Vec::new();
    for sql in [
        "SELECT id FROM fact",
        "SELECT l.id FROM fact l JOIN fact r ON l.id = r.id WHERE r.value IS NOT NULL",
    ] {
        let server = Server::serve(|request, _| table_request(request)).await;
        let (gate, _) = server
            .credentials()
            .bind(Instant::now() + Duration::from_secs(3))
            .await
            .unwrap();
        plan(Arc::new(gate), sql).await;
        let mut calls = server.calls.lock().unwrap().clone();
        assert!(calls.len() > 2);
        calls.sort_unstable();
        counts.push(calls);
    }
    assert_eq!(counts[0], counts[1]);
}

#[tokio::test]
async fn charged_busy_retries_inside_the_same_scan_attempt() {
    use crate::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let sends = Arc::new(AtomicUsize::new(0));
    let seen = sends.clone();
    let server = Server::serve(move |request, _| {
        if request.starts_with("POST /v1/scan-stream") {
            return Some(match seen.fetch_add(1, Ordering::Relaxed) {
                0 => response(
                    "503 Service Unavailable",
                    "x-axon-debited: 1\r\n",
                    br#"{"error":"busy"}"#,
                ),
                1 => response("409 Conflict", "", b""),
                _ => panic!("unexpected scan"),
            });
        }
        table_request(request)
    })
    .await;
    let (gate, _) = server
        .credentials()
        .bind(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    let gate = Arc::new(gate);
    let plan = plan(gate.clone(), "SELECT id FROM fact").await;
    let mut scan = None;
    plan.apply(|node| {
        if let Some(node) = node.downcast_ref::<crate::scan::Scan>() {
            scan = Some((
                node.node.plan.tasks[0].clone(),
                node.node.plan.schema.clone(),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    let (task, schema) = scan.unwrap();
    gate.reserve(1).unwrap();
    let runner = HttpScanRunner::through_guest_gate(gate.clone(), |_, _| {});
    let started = Instant::now();
    let outcome = runner
        .scan(
            ScanAttempt {
                job: "job".into(),
                stage: 0,
                stage_attempt: 0,
                task: 0,
                task_attempt: 0,
                scan: 1,
                slice: 0,
            },
            task,
            schema,
        )
        .await;
    assert_eq!(
        sends.load(Ordering::Relaxed),
        2,
        "charged busy ended the task attempt before a resend"
    );
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert!(matches!(outcome, Err(ScanError::Terminal)));
    assert_eq!(*gate.stopped.borrow(), Some("guest_gate_conflict"));
}

#[tokio::test]
async fn charged_busy_waits_one_two_four_and_does_not_send_a_fifth_request() {
    use crate::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let times = Arc::new(Mutex::new(Vec::new()));
    let seen = times.clone();
    let server = Server::serve(move |request, _| {
        if request.starts_with("POST /v1/scan-stream") {
            seen.lock().unwrap().push(Instant::now());
            return Some(response(
                "503 Service Unavailable",
                "x-axon-debited: 1\r\n",
                br#"{"error":"busy"}"#,
            ));
        }
        table_request(request)
    })
    .await;
    let gate = Arc::new(Gate::new(
        server.credentials(),
        Instant::now() + Duration::from_secs(15),
        Limits {
            metadata: 512,
            scan: 256,
            upload: 160,
        },
    ));
    let physical = plan(gate.clone(), "SELECT id FROM fact").await;
    let mut scan = None;
    physical
        .apply(|node| {
            if let Some(node) = node.downcast_ref::<crate::scan::Scan>() {
                scan = Some((
                    node.node.plan.tasks[0].clone(),
                    node.node.plan.schema.clone(),
                ));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    let (task, schema) = scan.unwrap();
    gate.reserve(1).unwrap();
    let runner = HttpScanRunner::through_guest_gate(gate.clone(), |_, _| {});
    let result = runner
        .scan(
            ScanAttempt {
                job: "job".into(),
                stage: 0,
                stage_attempt: 0,
                task: 0,
                task_attempt: 0,
                scan: 1,
                slice: 0,
            },
            task,
            schema,
        )
        .await;
    assert!(matches!(result, Err(ScanError::Terminal)));
    assert_eq!(*gate.stopped.borrow(), Some("guest_scan_retries_exhausted"));
    assert_eq!(gate.units.lock().unwrap().retries, 61);
    let times = times.lock().unwrap();
    assert_eq!(times.len(), 4);
    for (pair, secs) in times.windows(2).zip([1, 2, 4]) {
        assert!(pair[1] - pair[0] >= Duration::from_secs(secs));
    }
}

#[tokio::test]
async fn charged_busy_wait_stops_when_the_guest_is_cancelled() {
    use crate::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    let seen = Arc::new(tokio::sync::Notify::new());
    let busy = seen.clone();
    let server = Server::serve(move |request, _| {
        if request.starts_with("POST /v1/scan-stream") {
            busy.notify_one();
            return Some(response(
                "503 Service Unavailable",
                "x-axon-debited: 1\r\n",
                br#"{"error":"busy"}"#,
            ));
        }
        table_request(request)
    })
    .await;
    let (gate, _) = server
        .credentials()
        .bind(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    let gate = Arc::new(gate);
    let physical = plan(gate.clone(), "SELECT id FROM fact").await;
    let mut scan = None;
    physical
        .apply(|node| {
            if let Some(node) = node.downcast_ref::<crate::scan::Scan>() {
                scan = Some((
                    node.node.plan.tasks[0].clone(),
                    node.node.plan.schema.clone(),
                ));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    let (task, schema) = scan.unwrap();
    gate.reserve(1).unwrap();
    let runner = HttpScanRunner::through_guest_gate(gate.clone(), |_, _| {});
    let scan = tokio::spawn(async move {
        runner
            .scan(
                ScanAttempt {
                    job: "job".into(),
                    stage: 0,
                    stage_attempt: 0,
                    task: 0,
                    task_attempt: 0,
                    scan: 1,
                    slice: 0,
                },
                task,
                schema,
            )
            .await
    });
    seen.notified().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.reject("guest_scan_stopped");
    let result = timeout_at(Instant::now() + Duration::from_millis(500), scan)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ScanError::Terminal)));
    assert_eq!(
        server
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.contains("scan-stream"))
            .count(),
        1
    );
}

#[tokio::test]
async fn stop_during_silent_scan_closes_the_charged_send() {
    use crate::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
    use arrow::datatypes::Schema;
    use axon_scan_task::{ScanTask, ScanTaskV1};

    let accepted = Arc::new(tokio::sync::Notify::new());
    let seen = accepted.clone();
    let server = Server::serve(move |request, _| {
        assert!(request.starts_with("POST /v1/scan-stream"));
        seen.notify_one();
        Some(Vec::new())
    })
    .await;
    let gate = Arc::new(Gate::new(
        server.credentials(),
        Instant::now() + Duration::from_secs(90),
        Limits {
            metadata: 512,
            scan: 256,
            upload: 160,
        },
    ));
    gate.reserve(1).unwrap();
    let task = ScanTaskV1::from_json(include_str!(
        "../../../../../crates/scan-task/tests/fixtures/plain.json"
    ))
    .unwrap();
    let runner = HttpScanRunner::through_guest_gate(gate.clone(), |_, _| {});
    let scan = tokio::spawn(async move {
        runner
            .scan(
                ScanAttempt {
                    job: "job".into(),
                    stage: 0,
                    stage_attempt: 0,
                    task: 0,
                    task_attempt: 0,
                    scan: 1,
                    slice: 0,
                },
                ScanTask::V1(task),
                Arc::new(Schema::empty()),
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), accepted.notified())
        .await
        .unwrap();
    gate.reject("guest_scan_stopped");
    let result = tokio::time::timeout(Duration::from_millis(500), scan)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(result, Err(ScanError::Terminal)));
    tokio::time::timeout(Duration::from_millis(500), server.disconnected.notified())
        .await
        .unwrap();
    assert_eq!(gate.scan_sends(&identity(1, 0)), 1);
    assert_eq!(server.calls.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn hung_scan_connect_times_out_and_stays_charged() {
    use crate::{HttpScanRunner, ScanAttempt, ScanError, ScanRunner};
    use arrow::datatypes::Schema;
    use axon_scan_task::{ScanTask, ScanTaskV1};

    let started = Instant::now();
    let gate = Arc::new(Gate::new(
        Credentials::new(Door::Pending, "job", "attempt", "boot").unwrap(),
        started + Duration::from_secs(90),
        Limits {
            metadata: 512,
            scan: 256,
            upload: 160,
        },
    ));
    gate.reserve(1).unwrap();
    let mut task = ScanTaskV1::from_json(include_str!(
        "../../../../../crates/scan-task/tests/fixtures/plain.json"
    ))
    .unwrap();
    task.limits.deadline_ms = 2000;
    let runner = HttpScanRunner::through_guest_gate(gate.clone(), |_, _| {});
    let open = runner.scan(
        ScanAttempt {
            job: "job".into(),
            stage: 0,
            stage_attempt: 0,
            task: 0,
            task_attempt: 0,
            scan: 1,
            slice: 0,
        },
        ScanTask::V1(task),
        Arc::new(Schema::empty()),
    );
    let mut open = std::pin::pin!(open);
    assert!(futures::poll!(&mut open).is_pending());
    assert_eq!(
        gate.scan_sends(&identity(1, 0)),
        1,
        "charge before connecting"
    );
    tokio::time::advance(Duration::from_secs(31)).await;
    assert!(futures::poll!(&mut open).is_pending());
    assert!(matches!(open.await, Err(ScanError::Transient)));
    assert!((Duration::from_secs(32)..Duration::from_secs(33)).contains(&started.elapsed()));
    assert_eq!(gate.scan_sends(&identity(1, 0)), 1);
}

fn join_table_request(request: &str) -> Option<Vec<u8>> {
    let uri = request
        .lines()
        .next()
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .unwrap();
    let (route, query) = uri.split_once('?')?;
    let params: BTreeMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let key = params.get("key").or_else(|| params.get("prefix")).unwrap();
    let root = key.split('/').next().unwrap();
    let files = if root == "fact" { 15 } else { 1 };
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../crates/scan-coordinator/tests/data/multi-rg-dv");
    let single = fixture.join("part-00001-single-rg.snappy.parquet");
    let log = || {
        let original =
            std::fs::read_to_string(fixture.join("_delta_log/00000000000000000000.json")).unwrap();
        let mut lines: Vec<_> = original.lines().take(3).map(str::to_owned).collect();
        for index in 0..files {
            lines.push(json!({"add":{"path":format!("{index}.parquet"),"size":858,
                "modificationTime":1,"dataChange":true,"partitionValues":{},"stats":"{\"numRecords\":10}"}}).to_string());
        }
        lines.join("\n") + "\n"
    };
    match route {
        "/v1/metadata/list" => Some(response(
            "200 OK",
            "",
            json!({"objects":[{
                "key":format!("{root}/_delta_log/00000000000000000000.json"),
                "size":log().len(),"uploaded":"2026-01-01T00:00:00Z"
            }]})
            .to_string()
            .as_bytes(),
        )),
        "/v1/metadata/object" => {
            let bytes = if key.ends_with("00000000000000000000.json") {
                log().into_bytes()
            } else if key.ends_with(".parquet") {
                std::fs::read(single).unwrap()
            } else {
                return Some(response("404 Not Found", "", b""));
            };
            Some(
                match request
                    .lines()
                    .find_map(|line| line.strip_prefix("range: bytes="))
                {
                    Some(range) => {
                        let (start, end) = range.split_once('-').unwrap();
                        let start = start.parse::<usize>().unwrap();
                        let end = end.parse::<usize>().unwrap().min(bytes.len() - 1);
                        response(
                            "206 Partial Content",
                            &format!("content-range: bytes {start}-{end}/{}\r\n", bytes.len()),
                            &bytes[start..=end],
                        )
                    }
                    None => response("200 OK", "", &bytes),
                },
            )
        }
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn guest_rejects_repeated_cross_and_range_build_before_scanning() {
    use crate::TrustedQuery;

    let mut mismatches = Vec::new();
    for sql in [
        "SELECT d.id, f.id FROM dim d CROSS JOIN fact f",
        "SELECT d.id, f.id FROM dim d JOIN fact f ON f.id BETWEEN d.id AND d.id + 2",
    ] {
        let server = Server::serve(|request, _| {
            if request.starts_with("POST /v1/scan-stream") {
                return Some(response("409 Conflict", "", b""));
            }
            join_table_request(request)
        })
        .await;
        let gate = Arc::new(Gate::new(
            server.credentials(),
            Instant::now() + Duration::from_secs(15),
            Limits {
                metadata: 512,
                scan: 256,
                upload: 160,
            },
        ));
        let tables = ["dim", "fact"]
            .map(|name| TableSpec {
                name: name.into(),
                root: format!("s3://tables/{name}/"),
                snapshot_version: 0,
                columns: Vec::new(),
                target_task_bytes: 1,
                limits: TaskLimitsV2 {
                    max_buffered_bytes: ROW_GROUP_BYTES,
                    max_output_bytes: 1 << 30,
                    max_groups: 1024,
                    max_distinct_values: 1024,
                    deadline_ms: 75_000,
                },
            })
            .into();
        let outcome = TrustedQuery::start_guest_test(sql.into(), tables, gate)
            .unwrap()
            .finish()
            .await;
        let calls = server.calls.lock().unwrap();
        let scans = calls
            .iter()
            .filter(|call| call.contains("scan-stream"))
            .count();
        if !matches!(outcome, Err(datafusion::common::DataFusionError::Execution(ref code)) if code == "guest_scan_repeated_build")
            || scans != 0
        {
            mismatches.push(format!("{sql}: {outcome:?}; sent {scans} scan requests"));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:?}");
}

#[tokio::test]
async fn publish_deadline_before_first_send() {
    let server = Server::serve(|_, _| None).await;
    let gate = Gate::new(
        server.credentials(),
        Instant::now(),
        Limits {
            metadata: 0,
            scan: 0,
            upload: 0,
        },
    );
    let summary = serde_json::from_value(json!({"count": 1, "totalBytes": 128})).unwrap();
    let outcome = crate::guest::result::publish(&gate, summary).await;
    assert_eq!(outcome, Err("guest_publish_deadline"));
    assert!(server.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn publish_deadline_after_connect_failure_before_send() {
    // No connection can be made to TCP port zero.
    let gate = Gate::new(
        Credentials::new(
            Door::Loopback(([127, 0, 0, 1], 0).into()),
            "job",
            "attempt",
            "boot",
        )
        .unwrap(),
        Instant::now() + Duration::from_millis(200),
        Limits {
            metadata: 0,
            scan: 0,
            upload: 0,
        },
    );
    let summary = serde_json::from_value(json!({"count": 1, "totalBytes": 128})).unwrap();
    let outcome = crate::guest::result::publish(&gate, summary).await;
    assert_eq!(outcome, Err("guest_publish_deadline"));
}
