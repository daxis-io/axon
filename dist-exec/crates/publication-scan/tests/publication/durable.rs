//! Cross-process journal checks, with the same genuine Parquet inputs as the original CLI.
use super::*;
use rustix::fs::{fcntl_getfl, fcntl_setfl, OFlags};
use std::{
    fs::{self, File, Permissions},
    io::{pipe, ErrorKind, Read},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

struct Journal {
    _temp: tempfile::TempDir,
    path: PathBuf,
}

impl Journal {
    fn new() -> Self {
        let temp = tempfile::Builder::new()
            .permissions(Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        let path = temp.path().canonicalize().unwrap();
        Self { _temp: temp, path }
    }

    fn command(&self, op: &str) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon-publication-scan"));
        cmd.env_clear().arg(op).arg(&self.path);
        cmd
    }

    fn scan(&self, request: &Value) -> Output {
        let mut child = self
            .command("--store")
            .arg(seal(request))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(&wire(request))
            .unwrap();
        child.wait_with_output().unwrap()
    }

    fn lookup(&self, request: &Value) -> Output {
        self.command("--lookup")
            .arg(request["invocation"].as_str().unwrap())
            .arg(seal(request))
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }

    fn record(&self, request: &Value) -> PathBuf {
        self.path.join(request["invocation"].as_str().unwrap())
    }

    fn prune(&self) -> Value {
        let reply = self.command("--prune").output().unwrap();
        assert!(reply.status.success(), "{:?}", reply.stderr);
        serde_json::from_slice(&reply.stdout).unwrap()
    }
}

fn denied(output: Output, reason: Refusal) {
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        format!("{reason}\n")
    );
}

fn wait_until(time_ms: u64) {
    thread::sleep(Duration::from_millis(
        time_ms.saturating_sub(EpochClock.now_ms()) + 5,
    ));
}

#[test]
fn kill_after_durable_publication_before_first_reply_byte_then_lookup_after_deadline() {
    let journal = Journal::new();
    let mut request = fixture();
    let deadline = EpochClock.now_ms() + 1500;
    request["deadline_ms"] = json!(deadline);
    let expected = cli(&wire(&request), &seal(&request));
    assert!(expected.status.success());
    denied(journal.lookup(&request), Refusal::NotFound);
    // Fill a real stdout pipe before handing the write side to the scanner.
    // No production fault hooks. A committed receipt is observable while write_all blocks.
    let (mut read, mut write) = pipe().unwrap();
    let flags = fcntl_getfl(&write).unwrap();
    fcntl_setfl(&write, flags | OFlags::NONBLOCK).unwrap();
    let mut filled = 0;
    loop {
        match write.write(&[0; 1024]) {
            Ok(n) => filled += n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) => panic!("{e}"),
        }
    }
    fcntl_setfl(&write, flags).unwrap();
    let mut child = journal
        .command("--store")
        .arg(seal(&request))
        .stdin(Stdio::piped())
        .stdout(Stdio::from(write))
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&wire(&request))
        .unwrap();
    let start = Instant::now();
    let recovered = loop {
        let observed = journal.lookup(&request);
        if observed.status.success() {
            break observed.stdout;
        }
        if start.elapsed() > Duration::from_secs(5) {
            let _ = child.kill();
            let _ = child.wait();
            panic!("commit not observed: {:?}", observed.stderr);
        }
        thread::sleep(Duration::from_millis(5));
    };
    assert!(child.try_wait().unwrap().is_none());
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let mut observed = Vec::new();
    read.read_to_end(&mut observed).unwrap();
    assert_eq!(
        observed,
        vec![0; filled],
        "a receipt byte escaped before the kill"
    );
    assert_eq!(recovered, expected.stdout);
    let path = journal.record(&request);
    let ino = path.metadata().unwrap().ino();
    wait_until(deadline);
    denied(cli(&wire(&request), &seal(&request)), Refusal::Expired);
    assert_eq!(journal.lookup(&request).stdout, recovered);
    assert_eq!(journal.scan(&request).stdout, recovered);
    assert_eq!(path.metadata().unwrap().ino(), ino);
    let record = fs::read_to_string(path).unwrap();
    assert!(!record.contains(request["objects"]["orders"].as_str().unwrap()));
}

#[test]
fn published_request_rejects_rebinding_even_with_fresh_approval() {
    let journal = Journal::new();
    let request = fixture();
    let receipt = journal.scan(&request);
    assert!(receipt.status.success());
    for field in [
        "scope",
        "branch",
        "deadline_ms",
        "publication",
        "expires_ms",
    ] {
        let mut other = request.clone();
        match field {
            "publication" => file(&mut other, "orders", &parquet(&[77], false, 4096), 1),
            "expires_ms" => other["publication"][field] = json!(EpochClock.now_ms() + 40_000),
            "deadline_ms" => other[field] = json!(EpochClock.now_ms() + 25_000),
            _ => {
                other[field] = json!(sha256_hex(b"different"));
                other["publication"][field] = other[field].clone();
                for name in ["orders", "refunds"] {
                    other["publication"]["tables"][name]["table_id"] =
                        json!(seal(&json!([other["scope"], other["branch"], name])));
                }
            }
        }
        repin(&mut other);
        denied(journal.lookup(&other), Refusal::Integrity);
        denied(journal.scan(&other), Refusal::Integrity);
    }
    assert_eq!(journal.lookup(&request).stdout, receipt.stdout);
}

#[test]
fn pending_state_without_a_process_never_dispatches_and_prune_keeps_it() {
    let journal = Journal::new();
    let request = fixture();
    assert!(journal.scan(&request).status.success());
    let path = journal.record(&request);
    // Reconstruct the exact persisted claim state of a stopped worker and leave
    // its unselected result beside it as if death preceded the final rename.
    let mut record: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    fs::copy(&path, journal.path.join(".writing")).unwrap();
    record["entry"]["status"] = json!("Pending");
    record["sha256"] = json!(seal(&record["entry"]));
    fs::write(&path, wire(&record)).unwrap();
    denied(journal.lookup(&request), Refusal::Unknown);
    denied(journal.scan(&request), Refusal::Unknown);
    assert_eq!(journal.prune(), json!({"removed":0,"retained":1}));
    assert!(!journal.path.join(".writing").exists());
    denied(journal.lookup(&request), Refusal::Unknown);
    assert_eq!(fs::read(path).unwrap(), wire(&record));
}

#[test]
fn expired_results_are_inaccessible_before_and_after_repeated_cleanup() {
    let journal = Journal::new();
    let mut request = fixture();
    let expiry = EpochClock.now_ms() + 1200;
    request["publication"]["expires_ms"] = json!(expiry);
    repin(&mut request);
    assert!(journal.scan(&request).status.success());
    let mut live = fixture();
    live["invocation"] = json!(sha256_hex(b"live"));
    let other = journal.scan(&live);
    assert!(other.status.success());
    wait_until(expiry);
    denied(journal.lookup(&request), Refusal::Expired);
    assert_eq!(journal.prune(), json!({"removed":1,"retained":1}));
    assert_eq!(journal.prune(), json!({"removed":0,"retained":1}));
    denied(journal.lookup(&request), Refusal::NotFound);
    denied(journal.scan(&request), Refusal::Expired);
    assert_eq!(journal.lookup(&live).stdout, other.stdout);
}

#[test]
fn private_directory_lock_and_damaged_state_fail_closed() {
    let journal = Journal::new();
    let request = fixture();
    fs::set_permissions(&journal.path, Permissions::from_mode(0o755)).unwrap();
    denied(journal.scan(&request), Refusal::Invalid);
    fs::set_permissions(&journal.path, Permissions::from_mode(0o700)).unwrap();
    let lock = File::open(&journal.path).unwrap();
    lock.lock().unwrap();
    denied(journal.lookup(&request), Refusal::Unavailable);
    drop(lock);
    assert!(journal.scan(&request).status.success());
    let path = journal.record(&request);
    fs::write(&path, b"{").unwrap();
    denied(journal.lookup(&request), Refusal::Integrity);
    denied(journal.scan(&request), Refusal::Integrity);
    denied(
        journal.command("--prune").output().unwrap(),
        Refusal::Integrity,
    );
    assert_eq!(fs::read(path).unwrap(), b"{");
}

#[test]
fn failed_second_task_is_terminal_with_no_partial_receipt() {
    let journal = Journal::new();
    let mut request = fixture();
    file(
        &mut request,
        "refunds",
        &parquet(&[i64::MAX, 1], false, 4096),
        2,
    );
    denied(journal.scan(&request), Refusal::Overflow);
    let path = journal.record(&request);
    let ino = path.metadata().unwrap().ino();
    denied(journal.lookup(&request), Refusal::Overflow);
    denied(journal.scan(&request), Refusal::Overflow);
    assert_eq!(path.metadata().unwrap().ino(), ino);
}

#[test]
fn invalid_approval_and_excessive_retention_cannot_consume_a_claim() {
    let journal = Journal::new();
    let mut request = fixture();
    let mut child = journal
        .command("--store")
        .arg(sha256_hex(b"other"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&wire(&request))
        .unwrap();
    denied(child.wait_with_output().unwrap(), Refusal::Integrity);
    request["publication"]["expires_ms"] = json!(EpochClock.now_ms() + 172_800_000);
    repin(&mut request);
    denied(journal.scan(&request), Refusal::Limit);
    denied(journal.lookup(&request), Refusal::NotFound);
    assert_eq!(journal.prune(), json!({"removed":0,"retained":0}));
}

#[test]
fn competing_publishers_cannot_adopt_the_same_invocation() {
    let journal = Journal::new();
    let first = fixture();
    let mut second = first.clone();
    file(&mut second, "orders", &parquet(&[91], false, 4096), 1);
    let a = cli(&wire(&first), &seal(&first));
    let b = cli(&wire(&second), &seal(&second));
    assert!(a.status.success() && b.status.success());
    let barrier = std::sync::Barrier::new(2);
    let (left, right) = thread::scope(|scope| {
        let left = scope.spawn(|| {
            barrier.wait();
            journal.scan(&first)
        });
        let right = scope.spawn(|| {
            barrier.wait();
            journal.scan(&second)
        });
        (left.join().unwrap(), right.join().unwrap())
    });
    let (won, winner, expected, lost) = if left.status.success() {
        (left, &first, a, right)
    } else {
        (right, &second, b, left)
    };
    assert!(won.status.success());
    assert_eq!(won.stdout, expected.stdout);
    denied(lost, Refusal::Integrity);
    assert_eq!(journal.lookup(winner).stdout, expected.stdout);
    assert_eq!(journal.prune(), json!({"removed":0,"retained":1}));
}
