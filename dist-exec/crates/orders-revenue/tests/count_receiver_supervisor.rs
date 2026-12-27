//! Lifecycle tests for the opt-in COUNT receiver supervisor, run against the real Linux binaries
//! built from this package (`axon-count-receiver-supervisor`, `axon-count-receiver-exec`, and the
//! receiver `axon-orders-revenue`). The forwarder `axon-count-loopback` is a sibling binary of
//! another package; CI builds it before this suite. Nothing here reaches a provider, a registry or
//! a network: every profile is the receiver's synthetic hosted fixture in a private temp directory.
//! Run deliberately: `cargo test --locked -p axon-orders-revenue --features gate-suite --test count_receiver_supervisor`.
#![cfg(all(unix, target_os = "linux"))]

#[allow(dead_code)] // this suite uses only the fixture helpers
mod support;

use axon_object_commit::checksum::sha256_hex;
use axon_object_commit::{read_stop, set_stop, StopRecordV1};
use rustix::process::{kill_process, Pid, Signal};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::Duration,
};
use support::{hosted_fixture, private_dir};
use tokio::{
    io::AsyncWriteExt,
    process::{Child, Command},
    time::{sleep, timeout},
};
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

struct Fixture {
    root: tempfile::TempDir,
    config: BTreeMap<&'static str, String>,
    profile: Vec<u8>,
    sha: String,
    launch: String,
    bearer: String,
}

fn fixture() -> Result<Fixture, Box<dyn std::error::Error + Send + Sync>> {
    let root = private_dir()?;
    let (mut profile, config) = hosted_fixture(root.path())?;
    let launch = Uuid::new_v4().to_string();
    let bearer = "d".repeat(64);
    profile["readiness"] = json!({
        "launch_id": launch,
        "bearer_sha256": sha256_hex(bearer.as_bytes()),
    });
    let profile = serde_json::to_vec(&profile)?;
    let sha = sha256_hex(&profile);
    Ok(Fixture {
        root,
        config,
        profile,
        sha,
        launch,
        bearer,
    })
}

fn authority_fixture() -> Result<Fixture, Box<dyn std::error::Error + Send + Sync>> {
    let mut fx = fixture()?;
    let mut profile: Value = serde_json::from_slice(&fx.profile)?;
    let file_hash = sha256_hex(&[0; 548]);
    let manifest = json!([
        {"byte_size": 1, "path": "_delta_log/00000000000000000000.json", "sha256": sha256_hex(b"x")},
        {"byte_size": 548, "path": "a.parquet", "sha256": file_hash}
    ])
    .to_string();
    let manifest_sha = sha256_hex(manifest.as_bytes());
    profile["manifest_json"] = json!(manifest);
    profile["binding"]["manifest_sha256"] = json!(manifest_sha);
    profile["binding"]["table_uri"] = json!(format!(
        "r2://tables/synthetic-orders-v1/{manifest_sha}/{}/",
        "b".repeat(64)
    ));
    profile["binding"]["active_snapshot_sha256"] = json!(sha256_hex(
        json!([0, [["a.parquet", 548, file_hash]]])
            .to_string()
            .as_bytes()
    ));
    profile["hosted"]["planning_read_bytes"] = json!(16_384);
    profile["hosted"]["output_root"] = json!("r2://exchange/test-count-authority/");
    profile["max_scan_bytes"] = json!(33_316);
    fx.profile = serde_json::to_vec(&profile)?;
    fx.sha = sha256_hex(&fx.profile);
    fx.config.insert("COUNT_AUTHORITY_ADMISSION", "1".into());
    Ok(fx)
}

struct Supervisor {
    child: Child,
    ctl: PathBuf,
    forwarder: SocketAddr,
    pid: u32,
}

fn free_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    let address = listener.local_addr().expect("local address");
    drop(listener);
    address
}

fn spawn_supervisor(
    fx: &Fixture,
    forwarder: SocketAddr,
    sha: &str,
    launch: &str,
    startup: Duration,
) -> Supervisor {
    spawn_supervisor_with(fx, forwarder, sha, launch, startup, None)
}

/// As `spawn_supervisor`, and optionally with the readiness probe delayed by `probe_delay` before
/// each probe is sent, so a test can force a late answer.
fn spawn_supervisor_with(
    fx: &Fixture,
    forwarder: SocketAddr,
    sha: &str,
    launch: &str,
    startup: Duration,
    probe_delay: Option<Duration>,
) -> Supervisor {
    let ctl = fx.root.path().join("ctl");
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-count-receiver-supervisor"));
    command
        .arg(sha)
        .arg(launch)
        .arg(forwarder.to_string())
        .env_clear()
        .envs(&fx.config)
        .env("AXON_COUNT_RECEIVER_TEST_DIR", &ctl)
        .env(
            "AXON_COUNT_RECEIVER_TEST_STARTUP_MS",
            startup.as_millis().to_string(),
        )
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if let Some(delay) = probe_delay {
        command.env(
            "AXON_COUNT_RECEIVER_TEST_PROBE_DELAY_MS",
            delay.as_millis().to_string(),
        );
    }
    let child = command.spawn().expect("spawn the supervisor");
    let pid = child.id().expect("supervisor pid");
    Supervisor {
        child,
        ctl,
        forwarder,
        pid,
    }
}

async fn wait_for_socket(ctl: &Path) {
    for _ in 0..200 {
        if ctl.join("control.sock").exists() {
            return;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("the control socket never appeared");
}

struct Reply {
    success: bool,
    /// The helper's exit class: 0 ok, 1 supervisor refusal, 2 helper refusal, 3 wire failure.
    exit: Option<i32>,
    json: Value,
    stderr: String,
}

impl Reply {
    fn code(&self) -> Option<&str> {
        self.json["error"].as_str()
    }
}

/// Runs the fixed exec helper with `body` on stdin, exactly as an exec API would.
async fn deliver(ctl: &Path, kind: &str, body: &[u8]) -> Reply {
    let mut child = Command::new(env!("CARGO_BIN_EXE_axon-count-receiver-exec"))
        .arg(kind)
        .env_clear()
        .env("AXON_COUNT_RECEIVER_TEST_DIR", ctl)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn the exec helper");
    let mut stdin = child.stdin.take().expect("helper stdin");
    let _ = stdin.write_all(body).await;
    drop(stdin);
    let output = child.wait_with_output().await.expect("helper output");
    Reply {
        success: output.status.success(),
        exit: output.status.code(),
        json: serde_json::from_slice(&output.stdout).unwrap_or(Value::Null),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

async fn wait_exit(child: &mut Child) -> ExitStatus {
    timeout(Duration::from_secs(20), child.wait())
        .await
        .expect("the supervisor did not exit within the bound")
        .expect("wait on the supervisor")
}

fn terminate(child: &Child) {
    let pid = Pid::from_raw(child.id().expect("pid") as i32).expect("nonzero pid");
    kill_process(pid, Signal::TERM).expect("send TERM");
}

fn assert_closed(address: SocketAddr) {
    assert!(
        TcpStream::connect_timeout(&address, Duration::from_millis(500)).is_err(),
        "{address} still accepts connections"
    );
}

/// Names of the fixture's store entries, excluding the supervisor's control directory.
fn store_entries(root: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(root)
        .expect("store root")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| name != "ctl")
        .collect();
    names.sort();
    names
}

fn proc_stat(pid: u32) -> Option<(String, u32)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let open = stat.find('(')?;
    let close = stat.rfind(')')?;
    let comm = stat[open + 1..close].to_owned();
    let ppid = stat[close + 1..].split_whitespace().nth(1)?.parse().ok()?;
    Some((comm, ppid))
}

/// The supervisor's own children whose executable is `name`. The parent link comes from
/// /proc/<pid>/stat and the name from the full executable path. The 15-byte `comm` field is not
/// used: it truncates both child names, so matching it finds nothing.
fn owned_children(parent: u32, name: &str) -> Vec<u32> {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| proc_stat(*pid).is_some_and(|(_, ppid)| ppid == parent))
        .filter(|pid| {
            std::fs::read_link(format!("/proc/{pid}/exe"))
                .ok()
                .and_then(|exe| {
                    exe.file_name()
                        .and_then(|file| file.to_str())
                        .map(|file| file == name)
                })
                == Some(true)
        })
        .collect()
}

/// One bounded wait: polls `probe` every 50 ms for at most 5 s and returns its first value.
async fn wait_for<T>(mut probe: impl FnMut() -> Option<T>) -> Option<T> {
    for _ in 0..100 {
        if let Some(value) = probe() {
            return Some(value);
        }
        sleep(Duration::from_millis(50)).await;
    }
    None
}

/// True once `pid` has been reaped (its /proc entry is gone) within the bounded wait.
async fn gone(pid: u32) -> bool {
    wait_for(|| proc_stat(pid).is_none().then_some(()))
        .await
        .is_some()
}

async fn bound_supervisor(fx: &Fixture) -> Supervisor {
    let sup = spawn_supervisor(
        fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_secs(30),
    );
    wait_for_socket(&sup.ctl).await;
    sup
}

#[tokio::test]
async fn exact_delivery_reaches_ready_and_stops_cleanly() -> TestResult {
    let fx = fixture()?;
    let mut sup = bound_supervisor(&fx).await;

    // Readiness before any profile is refused, and the helper refuses a malformed bearer itself.
    let early = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert!(!early.success);
    assert_eq!(early.code(), Some("NOT_STARTED"));
    let malformed = deliver(&sup.ctl, "readiness", b"not-a-bearer").await;
    assert!(!malformed.success);
    assert!(malformed.stderr.contains("64-digit lowercase hex"));
    // The one allowed newline is the only extra byte: a second one exceeds the raw bound.
    let doubled = deliver(
        &sup.ctl,
        "readiness",
        format!("{}\n\n", fx.bearer).as_bytes(),
    )
    .await;
    assert!(!doubled.success);
    assert!(
        doubled.stderr.contains("exceeds 64 bytes"),
        "{}",
        doubled.stderr
    );

    // One changed byte is a different profile: refused by digest, nothing written.
    let mut changed = fx.profile.clone();
    changed[1] ^= 0x01;
    let wrong = deliver(&sup.ctl, "profile", &changed).await;
    assert_eq!(wrong.code(), Some("PROFILE_DIGEST_MISMATCH"));
    assert!(!sup.ctl.join("profile.json").exists());

    // The exact bytes are delivered once.
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);
    assert_eq!(delivered.json["state"].as_str(), Some("delivered"));
    let duplicate = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert_eq!(duplicate.code(), Some("DUPLICATE_DELIVERY"));

    // A readiness bearer that does not match the profile's digest is refused.
    let bearer_mismatch = deliver(&sup.ctl, "readiness", "e".repeat(64).as_bytes()).await;
    assert_eq!(bearer_mismatch.code(), Some("READINESS_BEARER_MISMATCH"));

    // The exact bearer (the helper strips one trailing newline) reaches ready with the pinned
    // launch and profile digest; the receiver's own bound address is reported.
    let before = store_entries(fx.root.path());
    let ready = deliver(&sup.ctl, "readiness", format!("{}\n", fx.bearer).as_bytes()).await;
    assert!(ready.success, "{}", ready.stderr);
    assert_eq!(ready.json["state"].as_str(), Some("ready"));
    assert_eq!(ready.json["profile_sha256"].as_str(), Some(fx.sha.as_str()));
    assert_eq!(ready.json["launch_id"].as_str(), Some(fx.launch.as_str()));
    assert!(ready.json["boot_id"]
        .as_str()
        .is_some_and(|id| Uuid::parse_str(id).is_ok()));
    // Readiness is a probe, not a query: the store is unchanged by it.
    assert_eq!(store_entries(fx.root.path()), before);

    // Ready is steady: a second readiness is refused and does not change the boot.
    let again = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert_eq!(again.code(), Some("ALREADY_READY"));

    let receiver: SocketAddr = ready.json["receiver"]
        .as_str()
        .expect("receiver address")
        .parse()?;
    terminate(&sup.child);
    let status = wait_exit(&mut sup.child).await;
    assert!(status.success(), "clean TERM must exit 0: {status}");
    assert_closed(sup.forwarder);
    assert_closed(receiver);
    assert_scrubbed(&sup.ctl, fx.profile.len());
    assert_no_listener(&sup.ctl);
    Ok(())
}

#[tokio::test]
async fn authority_supervisor_forwards_only_private_receiver_settings() -> TestResult {
    let mut fx = authority_fixture()?;
    for key in [
        "CONTROL_AWS_ENDPOINT",
        "CONTROL_AWS_ACCESS_KEY_ID",
        "CONTROL_AWS_SECRET_ACCESS_KEY",
        "CONTROL_READ_SECRET_ACCESS_KEY",
        "OUTPUT_AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ] {
        fx.config.insert(key, "synthetic".into());
    }
    fx.config
        .insert("COUNT_LOOPBACK_LISTEN", "127.0.0.1:1".into());
    let mut sup = bound_supervisor(&fx).await;
    assert!(deliver(&sup.ctl, "profile", &fx.profile).await.success);
    let ready = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert!(ready.success, "authority receiver should reach readiness");
    let pids = owned_children(sup.pid, "axon-orders-revenue");
    assert_eq!(pids.len(), 1);
    let wire = std::fs::read(format!("/proc/{}/environ", pids[0]))?;
    let env: BTreeMap<_, _> = wire
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let entry = std::str::from_utf8(entry).expect("fixture environment is UTF-8");
            entry
                .split_once('=')
                .expect("environment entry has a value")
        })
        .collect();
    assert_eq!(
        env.keys().copied().collect::<Vec<_>>(),
        [
            "COUNT_AUTHORITY_ADMISSION",
            "COUNT_DISPATCH_HMAC_KEY",
            "COUNT_LOOPBACK_LISTEN",
            "LEAF_SHARED_SECRET"
        ]
    );
    assert!(env["COUNT_AUTHORITY_ADMISSION"] == "1");
    assert!(env["COUNT_LOOPBACK_LISTEN"] == sup.forwarder.to_string());
    for key in ["COUNT_DISPATCH_HMAC_KEY", "LEAF_SHARED_SECRET"] {
        assert!(
            env[key] == fx.config[key],
            "private input was not passed: {key}"
        );
    }
    terminate(&sup.child);
    assert!(wait_exit(&mut sup.child).await.success());
    Ok(())
}

#[tokio::test]
async fn authority_receiver_refuses_raw_control_settings_on_direct_launch() -> TestResult {
    let fx = authority_fixture()?;
    let path = fx.root.path().join("authority-profile.json");
    let profile: Value = serde_json::from_slice(&fx.profile)?;
    let sha = support::write_profile(&path, &profile)?;
    for key in [
        "CONTROL_BUCKET",
        "CONTROL_LOCAL_STORE_ROOT",
        "CONTROL_AWS_ENDPOINT",
        "CONTROL_AWS_ACCESS_KEY_ID",
        "CONTROL_AWS_SECRET_ACCESS_KEY",
        "CONTROL_AWS_REGION",
        "CONTROL_AWS_ALLOW_HTTP",
        "CONTROL_READ_SECRET_ACCESS_KEY",
        "OUTPUT_AWS_ENDPOINT",
        "OUTPUT_URI_PREFIX",
        "AWS_SESSION_TOKEN",
        "AWS_SHARED_CREDENTIALS_FILE",
    ] {
        let child = Command::new(env!("CARGO_BIN_EXE_axon-orders-revenue"))
            .arg("--authorized-handoff")
            .arg(&path)
            .arg(&sha)
            .env_clear()
            .env("COUNT_AUTHORITY_ADMISSION", "1")
            .env("COUNT_LOOPBACK_LISTEN", "127.0.0.1:1")
            .env("LEAF_SHARED_SECRET", &fx.config["LEAF_SHARED_SECRET"])
            .env(
                "COUNT_DISPATCH_HMAC_KEY",
                &fx.config["COUNT_DISPATCH_HMAC_KEY"],
            )
            .env(key, "")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let result = timeout(Duration::from_secs(5), child.wait_with_output()).await??;
        assert!(!result.status.success(), "accepted a raw setting: {key}");
        assert!(
            result.stdout.is_empty(),
            "receiver bound with raw setting: {key}"
        );
        assert!(
            String::from_utf8_lossy(&result.stderr)
                .contains("COUNT authority admission forbids raw CONTROL settings"),
            "unexpected refusal for {key}"
        );
    }
    Ok(())
}

/// After a stop the launch has zeroed its own profile bytes and left the name as found. Nothing is
/// deleted: the entry is still there, at the same length, with no byte of the launch left in it.
fn assert_scrubbed(ctl: &Path, original_len: usize) {
    let bytes = std::fs::read(ctl.join("profile.json")).expect("the profile name is left as found");
    assert_eq!(bytes.len(), original_len, "the profile length is unchanged");
    assert!(
        bytes.iter().all(|byte| *byte == 0),
        "the profile bytes were not zeroed"
    );
}

/// After a stop the socket name is inert: nothing listens on it.
fn assert_no_listener(ctl: &Path) {
    assert!(
        std::os::unix::net::UnixStream::connect(ctl.join("control.sock")).is_err(),
        "the control socket still accepts connections after the stop"
    );
}

#[tokio::test]
async fn a_profile_for_another_launch_is_refused() -> TestResult {
    let fx = fixture()?;
    let other_launch = Uuid::new_v4().to_string();
    let mut sup = spawn_supervisor(
        &fx,
        free_port(),
        &fx.sha,
        &other_launch,
        Duration::from_secs(30),
    );
    wait_for_socket(&sup.ctl).await;
    let reply = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert_eq!(reply.code(), Some("PROFILE_LAUNCH_MISMATCH"));
    assert!(!sup.ctl.join("profile.json").exists());
    terminate(&sup.child);
    assert!(wait_exit(&mut sup.child).await.success());
    Ok(())
}

#[tokio::test]
async fn an_oversized_body_is_refused_by_the_helper_before_any_socket() -> TestResult {
    let absent = private_dir()?;
    let mut child = Command::new(env!("CARGO_BIN_EXE_axon-count-receiver-exec"))
        .arg("profile")
        .env_clear()
        .env("AXON_COUNT_RECEIVER_TEST_DIR", absent.path().join("none"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().expect("helper stdin");
    let body = [b'{'; 65_537];
    let _ = stdin.write_all(&body).await;
    drop(stdin);
    let output = child.wait_with_output().await?;
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("profile input exceeds 65536 bytes"),
        "{stderr}"
    );
    // The refusal is one structured line on stdout, naming the helper's own code.
    let line: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(line["error"].as_str(), Some("HELPER_INPUT"));
    Ok(())
}

#[tokio::test]
async fn a_failed_receiver_stops_the_supervisor_and_reaps_the_forwarder() -> TestResult {
    let fx = fixture()?;
    let mut sup = bound_supervisor(&fx).await;
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);
    let ready = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert!(ready.success, "{}", ready.stderr);

    // One bounded wait for both owned children, then exactly one of each.
    let (receiver_pids, forwarder_pids) = wait_for(|| {
        let receivers = owned_children(sup.pid, "axon-orders-revenue");
        let forwarders = owned_children(sup.pid, "axon-count-loopback");
        (!receivers.is_empty() && !forwarders.is_empty()).then_some((receivers, forwarders))
    })
    .await
    .expect("the supervisor owns a receiver and a forwarder");
    assert_eq!(receiver_pids.len(), 1, "one owned receiver");
    assert_eq!(forwarder_pids.len(), 1, "one owned forwarder");
    let receiver_pid = Pid::from_raw(receiver_pids[0] as i32).expect("pid");
    kill_process(receiver_pid, Signal::KILL)?;

    let status = wait_exit(&mut sup.child).await;
    assert!(!status.success(), "a failed child must fail the supervisor");
    assert!(
        gone(forwarder_pids[0]).await,
        "the surviving forwarder was not stopped and reaped"
    );
    assert_closed(sup.forwarder);
    Ok(())
}

#[tokio::test]
async fn term_during_startup_is_a_clean_stop() -> TestResult {
    let fx = fixture()?;
    let mut sup = bound_supervisor(&fx).await;
    // The forwarder is spawned after the socket is bound; wait for it so the stop is mid-startup.
    let forwarder_pids = wait_for(|| {
        let forwarders = owned_children(sup.pid, "axon-count-loopback");
        (!forwarders.is_empty()).then_some(forwarders)
    })
    .await
    .expect("the forwarder must be running before TERM");
    assert_eq!(forwarder_pids.len(), 1, "one owned forwarder before TERM");
    terminate(&sup.child);
    let status = wait_exit(&mut sup.child).await;
    assert!(status.success(), "{status}");
    assert_closed(sup.forwarder);
    for pid in forwarder_pids {
        assert!(gone(pid).await, "forwarder {pid} survived the stop");
    }
    Ok(())
}

#[tokio::test]
async fn the_startup_deadline_bounds_a_missing_profile() -> TestResult {
    let fx = fixture()?;
    let mut sup = spawn_supervisor(
        &fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_millis(1500),
    );
    let status = wait_exit(&mut sup.child).await;
    assert!(!status.success(), "a startup that never delivers must fail");
    assert_closed(sup.forwarder);
    Ok(())
}

#[tokio::test]
async fn a_forwarder_that_cannot_bind_fails_the_startup() -> TestResult {
    let fx = fixture()?;
    let held = TcpListener::bind("127.0.0.1:0")?;
    let mut sup = spawn_supervisor(
        &fx,
        held.local_addr()?,
        &fx.sha,
        &fx.launch,
        Duration::from_secs(30),
    );
    let status = wait_exit(&mut sup.child).await;
    assert!(
        !status.success(),
        "the forwarder exit must fail the startup"
    );
    drop(held);
    Ok(())
}

#[tokio::test]
async fn invalid_pins_are_refused_before_any_child_starts() -> TestResult {
    let fx = fixture()?;
    let attempts: [Vec<String>; 3] = [
        Vec::new(),
        vec!["ABC".into(), fx.launch.clone(), free_port().to_string()],
        vec![fx.sha.clone(), "not-a-uuid".into(), free_port().to_string()],
    ];
    for args in attempts {
        let mut child = Command::new(env!("CARGO_BIN_EXE_axon-count-receiver-supervisor"))
            .args(&args)
            .env_clear()
            .env("AXON_COUNT_RECEIVER_TEST_DIR", fx.root.path().join("ctl"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut stderr = child.stderr.take().expect("stderr");
        let status = wait_exit(&mut child).await;
        let mut text = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut stderr, &mut text).await?;
        assert!(!status.success(), "{args:?} must be refused");
        assert!(!text.is_empty(), "{args:?} must say why");
    }
    assert!(
        !fx.root.path().join("ctl").exists(),
        "no control directory on refusal"
    );
    Ok(())
}

/// The receiver enforces the profile's deadline at readiness, not at load: an expired profile starts,
/// its exact bytes are accepted, and then readiness is refused by the receiver's own 504. That
/// refusal is definitive (READINESS_DEADLINE), so it is never retried, and the supervisor stays up
/// until it is stopped.
#[tokio::test]
async fn an_expired_profile_is_a_definitive_readiness_refusal() -> TestResult {
    let root = private_dir()?;
    let (mut profile, config) = hosted_fixture(root.path())?;
    let launch = Uuid::new_v4().to_string();
    let bearer = "d".repeat(64);
    profile["readiness"] = json!({
        "launch_id": launch,
        "bearer_sha256": sha256_hex(bearer.as_bytes()),
    });
    profile["deadline_at_ms"] = json!(now_ms().saturating_sub(1_000));
    let bytes = serde_json::to_vec(&profile)?;
    let sha = sha256_hex(&bytes);
    let fx = Fixture {
        root,
        config,
        profile: bytes,
        sha,
        launch,
        bearer,
    };
    let mut sup = bound_supervisor(&fx).await;
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);

    let refused = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert!(!refused.success, "an expired profile must not become ready");
    assert_eq!(
        refused.code(),
        Some("READINESS_DEADLINE"),
        "{}",
        refused.stderr
    );
    assert_eq!(refused.json["detail"].as_str(), Some("status 504"));
    // The receiver's expiry is typed as such, and it is terminal: the launch fails at once rather
    // than waiting out the startup bound, and the children are stopped and reaped.
    assert_eq!(refused.json["cause"].as_str(), Some("receiver_expired"));
    assert!(
        !wait_exit(&mut sup.child).await.success(),
        "a deadline refusal ends the launch as a failure"
    );
    assert_closed(sup.forwarder);
    Ok(())
}

/// A probe with no answer inside its own bound is a refusal (READINESS_TIMEOUT), not a ready. The
/// startup then fails at its own deadline, which bounds the whole run.
#[tokio::test]
async fn a_probe_without_an_answer_in_its_bound_is_refused_and_the_startup_ends_at_its_deadline(
) -> TestResult {
    let fx = fixture()?;
    let started = std::time::Instant::now();
    let mut sup = spawn_supervisor_with(
        &fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_secs(8),
        Some(Duration::from_secs(20)),
    );
    wait_for_socket(&sup.ctl).await;
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);

    let late = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert_eq!(late.exit, Some(1), "{}", late.stderr);
    assert_eq!(late.code(), Some("READINESS_TIMEOUT"), "{}", late.json);
    assert!(
        late.json["state"].is_null(),
        "a timed-out probe must not report ready"
    );

    let status = wait_exit(&mut sup.child).await;
    assert!(!status.success(), "the startup must fail at its deadline");
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "the startup deadline bounds the whole run"
    );
    assert_closed(sup.forwarder);
    Ok(())
}

/// A probe that is still outstanding when the startup deadline falls inside its own bound is refused
/// as READINESS_DEADLINE, and the supervisor fails. The 3 s bound is larger than the 3 s budget, so
/// the deadline is what ends the probe.
#[tokio::test]
async fn a_probe_that_straddles_the_startup_deadline_is_refused_as_deadline() -> TestResult {
    let fx = fixture()?;
    let mut sup = spawn_supervisor_with(
        &fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_secs(3),
        Some(Duration::from_secs(20)),
    );
    wait_for_socket(&sup.ctl).await;
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);

    let late = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert_eq!(late.code(), Some("READINESS_DEADLINE"), "{}", late.json);
    assert_eq!(
        late.json["detail"].as_str(),
        Some("startup deadline reached during a probe")
    );
    assert_eq!(late.json["cause"].as_str(), Some("startup_deadline"));
    assert!(!wait_exit(&mut sup.child).await.success());
    Ok(())
}

/// A forwarder that dies while a probe is still in its delay must not produce a ready: the probe may
/// finish against a live receiver, but the children are checked again before ready is reported.
#[tokio::test]
async fn a_forwarder_that_dies_during_a_probe_never_reports_ready() -> TestResult {
    let fx = fixture()?;
    let mut sup = spawn_supervisor_with(
        &fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_secs(30),
        Some(Duration::from_secs(3)),
    );
    wait_for_socket(&sup.ctl).await;
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);
    let forwarder = wait_for(|| {
        let found = owned_children(sup.pid, "axon-count-loopback");
        (!found.is_empty()).then_some(found)
    })
    .await
    .expect("the forwarder is running");

    let ctl = sup.ctl.clone();
    let bearer = fx.bearer.clone();
    let probe = tokio::spawn(async move { deliver(&ctl, "readiness", bearer.as_bytes()).await });
    sleep(Duration::from_millis(800)).await;
    kill_process(
        Pid::from_raw(forwarder[0] as i32).expect("forwarder pid"),
        Signal::KILL,
    )?;

    let answer = timeout(Duration::from_secs(20), probe).await??;
    assert!(!answer.success, "{}", answer.json);
    assert_ne!(
        answer.json["state"].as_str(),
        Some("ready"),
        "{}",
        answer.json
    );
    assert_eq!(answer.code(), Some("SUPERVISOR_FAILED"), "{}", answer.json);
    assert!(answer.json["detail"]
        .as_str()
        .is_some_and(|detail| detail.contains("forwarder exited")));
    assert!(!wait_exit(&mut sup.child).await.success());
    Ok(())
}

/// Plants an entry this launch did not create, in a control directory the supervisor would otherwise
/// accept (mode 0700, owned by us). Returns the entry's path.
fn plant_entry(fx: &Fixture, name: &str) -> PathBuf {
    use std::os::unix::fs::DirBuilderExt as _;
    let ctl = fx.root.path().join("ctl");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&ctl)
        .expect("the control directory");
    let path = ctl.join(name);
    std::fs::write(&path, b"PRE").expect("the pre-existing entry");
    path
}

/// A control directory that is not fresh is refused before any child starts, and the entry in it is
/// left exactly as it was: a launch never deletes or replaces what it did not create.
#[tokio::test]
async fn a_non_fresh_control_directory_is_refused_before_any_child_starts() -> TestResult {
    let fx = fixture()?;
    let path = plant_entry(&fx, "profile.json");
    let mut sup = spawn_supervisor(
        &fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_secs(30),
    );
    assert!(!wait_exit(&mut sup.child).await.success());
    assert_eq!(
        std::fs::read(&path)?,
        b"PRE",
        "the pre-existing profile was touched"
    );
    Ok(())
}

/// A stale socket name is refused the same way: bind never replaces an existing entry.
#[tokio::test]
async fn a_stale_socket_name_is_refused_and_left_as_it_was() -> TestResult {
    let fx = fixture()?;
    let path = plant_entry(&fx, "control.sock");
    let mut sup = spawn_supervisor(
        &fx,
        free_port(),
        &fx.sha,
        &fx.launch,
        Duration::from_secs(30),
    );
    assert!(!wait_exit(&mut sup.child).await.success());
    assert_eq!(
        std::fs::read(&path)?,
        b"PRE",
        "the stale socket name was touched"
    );
    Ok(())
}

/// The entry this launch created is removed only while it is still that entry: one replaced by
/// another file is left alone.
#[tokio::test]
async fn an_owned_profile_replaced_by_another_entry_is_left_alone() -> TestResult {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let fx = fixture()?;
    let mut sup = bound_supervisor(&fx).await;
    let delivered = deliver(&sup.ctl, "profile", &fx.profile).await;
    assert!(delivered.success, "{}", delivered.stderr);

    // The receiver reads and validates its profile when it starts. Replacing the entry before that
    // read would make the receiver refuse it (its entry must be private), so the replacement waits
    // for the native ready reply: the receiver has loaded the profile by then.
    let ready = deliver(&sup.ctl, "readiness", fx.bearer.as_bytes()).await;
    assert!(ready.success, "{}", ready.stderr);
    assert_eq!(
        ready.json["state"].as_str(),
        Some("ready"),
        "{}",
        ready.json
    );

    // A private entry of this launch's own shape, so the test is about entry identity alone.
    let other = sup.ctl.join("other.tmp");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&other)?
        .write_all(b"OTHER")?;
    std::fs::rename(&other, sup.ctl.join("profile.json"))?;
    terminate(&sup.child);
    assert!(
        wait_exit(&mut sup.child).await.success(),
        "a replaced entry must not turn a clean stop into a failure"
    );
    assert_eq!(std::fs::read(sup.ctl.join("profile.json"))?, b"OTHER");
    Ok(())
}

/// What the fake supervisor does after it has read the helper's request to the client's half-close.
enum Answer {
    /// Writes these exact bytes and closes.
    Write(&'static [u8]),
    /// Closes without writing anything.
    Close,
    /// Holds the connection silently for this long, so the helper's own bound is what ends it.
    Hold(Duration),
}

/// Runs the helper with `kind` and a body that is valid for that kind, against a fake supervisor
/// that answers as `answer` says. `reply_timeout` shortens the helper's own read and write bound.
async fn run_helper(kind: &str, answer: Answer, reply_timeout: Option<Duration>) -> Reply {
    use std::io::{Read as _, Write as _};
    let dir = private_dir().expect("a private directory");
    let listener = std::os::unix::net::UnixListener::bind(dir.path().join("control.sock"))
        .expect("bind the fake control socket");
    let server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut request = Vec::new();
            let _ = stream.read_to_end(&mut request);
            match answer {
                Answer::Write(bytes) => {
                    let _ = stream.write_all(bytes);
                }
                Answer::Close => {}
                Answer::Hold(hold) => std::thread::sleep(hold),
            }
        }
    });
    // A body that is valid for the kind: a 64-digit bearer for readiness, any bytes for a profile.
    let body: Vec<u8> = if kind == "readiness" {
        "d".repeat(64).into_bytes()
    } else {
        b"{}".to_vec()
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-count-receiver-exec"));
    command
        .arg(kind)
        .env_clear()
        .env("AXON_COUNT_RECEIVER_TEST_DIR", dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(bound) = reply_timeout {
        command.env(
            "AXON_COUNT_RECEIVER_TEST_REPLY_TIMEOUT_MS",
            bound.as_millis().to_string(),
        );
    }
    let mut child = command.spawn().expect("spawn the exec helper");
    let mut stdin = child.stdin.take().expect("helper stdin");
    let _ = stdin.write_all(&body).await;
    drop(stdin);
    let output = child.wait_with_output().await.expect("helper output");
    server.join().expect("the fake supervisor");
    Reply {
        success: output.status.success(),
        exit: output.status.code(),
        json: serde_json::from_slice(&output.stdout).unwrap_or(Value::Null),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    }
}

/// The helper's replies, classified by exact shape and framing. Only the canonical one-line success
/// for the request's kind is a success; a well-formed refusal exits 1 with its stable code; every
/// wire failure is distinct and exits 3 with a structured line that never echoes the reply.
#[tokio::test]
async fn the_helper_classifies_each_reply_and_each_wire_failure() -> TestResult {
    const READY: &[u8] = b"{\"boot_id\":\"e02af116-ed3b-4501-9318-23f22ad90134\",\"launch_id\":\"1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed\",\"ok\":true,\"profile_sha256\":\"f845d054189e3c550296a8e793108c22bb23ec94734564d5c08c2a12b661d571\",\"receiver\":\"127.0.0.1:41291\",\"state\":\"ready\"}\n";

    // Success: the delivery and the readiness shapes, each exact for its kind.
    let delivered = run_helper(
        "profile",
        Answer::Write(b"{\"ok\":true,\"state\":\"delivered\"}\n"),
        None,
    )
    .await;
    assert_eq!(delivered.exit, Some(0), "{}", delivered.stderr);
    assert_eq!(delivered.json["state"].as_str(), Some("delivered"));
    let ready = run_helper("readiness", Answer::Write(READY), None).await;
    assert_eq!(ready.exit, Some(0), "{}", ready.stderr);
    assert_eq!(ready.json["state"].as_str(), Some("ready"));

    // A success for the other kind is malformed for this request.
    let wrong_kind = run_helper("profile", Answer::Write(READY), None).await;
    assert_eq!(wrong_kind.exit, Some(3), "{}", wrong_kind.stderr);
    assert_eq!(wrong_kind.code(), Some("HELPER_REPLY"));

    // Framing: pretty-printed and repeated lines are not one canonical line.
    let pretty = run_helper(
        "readiness",
        Answer::Write(b"{\n  \"ok\": true,\n  \"state\": \"ready\"\n}\n"),
        None,
    )
    .await;
    assert_eq!(pretty.code(), Some("HELPER_REPLY"), "{}", pretty.stderr);
    let repeated = run_helper(
        "profile",
        Answer::Write(
            b"{\"ok\":true,\"state\":\"delivered\"}\n{\"ok\":true,\"state\":\"delivered\"}\n",
        ),
        None,
    )
    .await;
    assert_eq!(repeated.exit, Some(3));
    assert_eq!(repeated.code(), Some("HELPER_REPLY"));

    // A truncated reply (no newline) is malformed, not a success.
    let truncated = run_helper(
        "profile",
        Answer::Write(b"{\"ok\":true,\"state\":\"delivered\"}"),
        None,
    )
    .await;
    assert_eq!(truncated.code(), Some("HELPER_REPLY"));

    // Well-formed refusals keep their stable code and their structured fields.
    let refused = run_helper(
        "readiness",
        Answer::Write(b"{\"cause\":\"receiver_expired\",\"detail\":\"status 504\",\"error\":\"READINESS_DEADLINE\",\"ok\":false}\n"),
        None,
    )
    .await;
    assert_eq!(refused.exit, Some(1), "{}", refused.stderr);
    assert_eq!(refused.code(), Some("READINESS_DEADLINE"));
    assert_eq!(refused.json["cause"].as_str(), Some("receiver_expired"));

    // Malformed content is never echoed, not even inside a helper refusal.
    let garbage = run_helper("profile", Answer::Write(b"garbage <script>\n"), None).await;
    assert_eq!(garbage.exit, Some(3), "{}", garbage.stderr);
    assert_eq!(garbage.code(), Some("HELPER_REPLY"));
    assert!(!garbage.json.to_string().contains("<script>"));
    assert!(!garbage.stderr.contains("<script>"));

    // Transport failures are distinct from one another and from any refusal.
    let closed = run_helper("profile", Answer::Close, None).await;
    assert_eq!(closed.exit, Some(3), "{}", closed.stderr);
    assert_eq!(closed.code(), Some("HELPER_NO_REPLY"));
    let silent = run_helper(
        "profile",
        Answer::Hold(Duration::from_secs(3)),
        Some(Duration::from_millis(300)),
    )
    .await;
    assert_eq!(silent.exit, Some(3), "{}", silent.stderr);
    assert_eq!(silent.code(), Some("HELPER_TIMEOUT"));

    let absent = private_dir()?;
    let unavailable = deliver(absent.path(), "profile", b"{}").await;
    assert_eq!(unavailable.exit, Some(3));
    assert_eq!(unavailable.code(), Some("HELPER_UNAVAILABLE"));
    Ok(())
}

/// Every regular file named `name` under `dir`, recursively.
fn files_named(dir: &Path, name: &str) -> std::io::Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            found.extend(files_named(&path, name)?);
        } else if path.file_name().and_then(|file| file.to_str()) == Some(name) {
            found.push(path);
        }
    }
    Ok(found)
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Exports one synthetic, exact profile for the in-image smoke (`scripts/guest-smoke.sh`). It runs
/// only when AXON_COUNT_RECEIVER_GUEST_EXPORT names a host directory; the regular suite skips it.
/// The guest sees the same directory at /var/lib/axon-guest. Files written: profile.json (the exact
/// bytes to deliver), profile.sha256, launch.txt, bearer.txt (synthetic, no newline), receiver.env
/// (the receiver environment with guest paths) and _ops/stop.json (the STOP record written by the
/// operator path `set_stop`, with no guard, fence or query).
#[tokio::test]
async fn guest_fixture_export() -> TestResult {
    let Some(export) = std::env::var_os("AXON_COUNT_RECEIVER_GUEST_EXPORT") else {
        return Ok(());
    };
    let host = PathBuf::from(export);
    std::fs::create_dir_all(&host)?;
    let (mut profile, config) = hosted_fixture(&host)?;
    let launch = Uuid::new_v4().to_string();
    let bearer = "d".repeat(64);
    profile["readiness"] = json!({
        "launch_id": launch,
        "bearer_sha256": sha256_hex(bearer.as_bytes()),
    });
    // The fixture's own minute is too short for a container start; this deadline still bounds it.
    profile["deadline_at_ms"] = json!(now_ms() + 600_000);

    // The operator's supported STOP path: the same output store and record that the `stop`
    // command writes. It is seeded while the paths are still host paths, so it lands in `host`.
    let lookup = |key: &str| config.get(key).cloned();
    let (root, store, _reach) = axon_front_door::deploy::output_only(&lookup)?;
    let stop = StopRecordV1::new(
        "ci-synthetic-stop",
        "synthetic stop for the in-image smoke",
        now_ms(),
    );
    set_stop(store.as_ref(), &root, &stop).await?;
    assert_eq!(
        read_stop(store.as_ref(), &root).await?.as_ref(),
        Some(&stop)
    );
    // Control records route through SplitStore into CONTROL_LOCAL_STORE_ROOT/<bucket>, so the STOP
    // object is not at a fixed place. Find the one record the store wrote, require `_ops/`, and
    // export its path relative to the directory for the smoke to observe.
    let stops = files_named(&host, "stop.json")?;
    assert_eq!(
        stops.len(),
        1,
        "the STOP record must be written once: {stops:?}"
    );
    assert_eq!(
        stops[0]
            .parent()
            .and_then(|dir| dir.file_name())
            .and_then(|name| name.to_str()),
        Some("_ops"),
        "the STOP record is not under _ops/: {:?}",
        stops[0]
    );
    let stop_relative = stops[0].strip_prefix(&host)?.to_string_lossy().into_owned();
    std::fs::write(
        host.join("stop-record.relpath"),
        format!("{stop_relative}\n"),
    )?;

    // Rewrite the host directory to the guest mount, once, in the profile and the environment.
    let guest = "/var/lib/axon-guest";
    let host_text = host.to_string_lossy().into_owned();
    let rewrite = |text: &str| text.replace(host_text.as_str(), guest);
    let profile_bytes = rewrite(serde_json::to_string(&profile)?.as_str()).into_bytes();
    let sha = sha256_hex(&profile_bytes);
    std::fs::write(host.join("profile.json"), &profile_bytes)?;
    std::fs::write(host.join("profile.sha256"), format!("{sha}\n"))?;
    std::fs::write(host.join("launch.txt"), format!("{launch}\n"))?;
    std::fs::write(host.join("bearer.txt"), &bearer)?;
    let env: String = config
        .iter()
        .map(|(key, value)| format!("{key}={}\n", rewrite(value.as_str())))
        .collect();
    std::fs::write(host.join("receiver.env"), env)?;
    Ok(())
}
