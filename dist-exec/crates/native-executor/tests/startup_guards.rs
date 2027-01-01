//! The binary's startup guards: an executor without an output configuration must say it is
//! scan-only (`SCAN_ONLY=1`), and a STOP cache longer than `MAX_STOP_CHECK` is refused.
use std::process::Command;

fn executor(work: &std::path::Path) -> Command {
    let tables = work.join("tables");
    std::fs::create_dir_all(&tables).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-native-executor"));
    command
        .env_clear()
        .env("TMPDIR", work)
        .env("LEAF_SHARED_SECRET", "startup-secret")
        .env("TABLE_URI_PREFIX", "s3://tables/")
        .env("ALLOW_ROOT_PREFIX", "1")
        .env("ENABLE_TEST_LOCAL_STORE", "1")
        .env("LOCAL_STORE_ROOT", &tables)
        .env("SCRATCH_DIR", work.join("scratch"))
        .env("LISTEN_ADDR", "127.0.0.1:0");
    command
}

#[test]
fn partial_or_overlapping_worker_accounting_configuration_is_rejected() {
    for bucket in ["tables", "exports", "control", ""] {
        let work = tempfile::tempdir().unwrap();
        let output = executor(work.path())
            .env("OUTPUT_URI_PREFIX", "s3://exports/test/")
            .env("OUTPUT_LOCAL_STORE_ROOT", work.path())
            .env("CONTROL_BUCKET", "control")
            .env("CONTROL_LOCAL_STORE_ROOT", work.path())
            .env(
                "AXON_WORKER_TENANTS",
                r#"[{"id":"alpha","max_cpu_slots":1,"max_memory_bytes":4096}]"#,
            )
            .env("AXON_ATTEMPT_BUCKET", bucket)
            .env("AXON_ATTEMPT_AWS_ACCESS_KEY_ID", "synthetic-access")
            .env("AXON_ATTEMPT_AWS_SECRET_ACCESS_KEY", "never-log-this-value")
            .env("AXON_ATTEMPT_AWS_REGION", "us-east-2")
            .env("LISTEN_ADDR", "invalid")
            .output()
            .unwrap();
        assert!(!output.status.success());
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains("AXON_WORKER_TENANTS"), "{err}");
        assert!(!err.contains("never-log-this-value"));
    }
    let work = tempfile::tempdir().unwrap();
    let failed = executor(work.path())
        .env("SCAN_ONLY", "1")
        .env("AXON_ATTEMPT_BUCKET", "dedicated")
        .env("LISTEN_ADDR", "invalid")
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&failed.stderr).contains("AXON_WORKER_TENANTS"));
}

#[test]
fn an_executor_without_output_must_be_explicitly_scan_only() {
    let work = tempfile::tempdir().unwrap();
    let output = executor(work.path()).output().unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("SCAN_ONLY=1"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn a_stop_cache_over_the_cap_is_refused() {
    let work = tempfile::tempdir().unwrap();
    let output = executor(work.path())
        .env("SCAN_ONLY", "1")
        .env("STOP_CHECK_MS", "5000")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("STOP_CHECK_MS"));
}

#[test]
fn invalid_or_unavailable_process_limits_fail_closed() {
    let work = tempfile::tempdir().unwrap();
    for invalid in ["", "no", "-1", "0", "1", "18446744073709551615"] {
        let output = executor(work.path())
            .env("MAX_PROCESS_BYTES", invalid)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && err.contains("MAX_PROCESS_BYTES"),
            "{invalid}: {err}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn per_slot_bodies_must_fit_alongside_all_task_shares() {
    let work = tempfile::tempdir().unwrap();
    let output = executor(work.path())
        .env("MAX_PROCESS_BYTES", "1073741824")
        .env("MAX_BUFFERED_BYTES", "134217728")
        .env("MAX_CONCURRENT_SCANS", "2")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("MAX_BODY_BYTES", "536870912")
        .env("SCAN_ONLY", "1")
        .env("LISTEN_ADDR", "invalid")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && err.contains("2 request bodies"),
        "{err}"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn executor_decodes_parquet_under_one_kernel_limit_for_both_slots() {
    use axon_scan_task::{AggStateV1, LeafPayloadV1, ScalarV1, ScanTaskV1};
    use std::time::Duration;
    let work = tempfile::tempdir().unwrap();
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let mut child = tokio::process::Command::from(executor(work.path()))
        .kill_on_drop(true)
        .env("LISTEN_ADDR", addr.to_string())
        .env("MAX_PROCESS_BYTES", "1073741824")
        .env("MAX_BUFFERED_BYTES", "134217728")
        .env("MAX_CONCURRENT_SCANS", "2")
        .env("TOKIO_WORKER_THREADS", "2")
        .env("SCAN_ONLY", "1")
        .env(
            "LOCAL_STORE_ROOT",
            concat!(env!("CARGO_MANIFEST_DIR"), "/../scan-leaf/tests/data"),
        )
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while tokio::net::TcpStream::connect(addr).await.is_err() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "executor failed to start"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let pid = child.id().unwrap();
    let limits = std::fs::read_to_string(format!("/proc/{pid}/limits")).unwrap();
    let address = limits
        .lines()
        .find(|l| l.starts_with("Max address space"))
        .unwrap();
    eprintln!("executor {address}");
    assert_eq!(
        address
            .split_whitespace()
            .skip(3)
            .take(2)
            .collect::<Vec<_>>(),
        ["1073741824"; 2]
    );
    let client = axon_leaf_client::LeafClient::new(
        vec![format!("http://{addr}")],
        "startup-secret".into(),
        2,
    )
    .unwrap();
    let first: ScanTaskV1 =
        serde_json::from_str(include_str!("data/table-with-dv-small.json")).unwrap();
    let mut second = first.clone();
    second.task_id.push_str("-2");
    let (a, b) = tokio::join!(client.execute(&first), client.execute(&second));
    for answer in [a, b] {
        let result = answer.unwrap();
        assert_eq!(result.metrics.rows_read, 10);
        let LeafPayloadV1::PartialAggregates { groups } = result.outcome.unwrap() else {
            panic!("missing aggregates")
        };
        assert_eq!(
            groups[0].states,
            [
                AggStateV1::Count(8),
                AggStateV1::Sum(Some(ScalarV1::Int64(36)))
            ]
        );
    }
    child.kill().await.unwrap();
}
