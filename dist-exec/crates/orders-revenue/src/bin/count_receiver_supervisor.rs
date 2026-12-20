//! Opt-in startup supervisor for the private COUNT receiver image (Linux). It owns exactly two
//! children, both resolved next to this binary: the loopback forwarder `axon-count-loopback` and
//! the receiver `axon-orders-revenue --authorized-handoff`. It is selected with
//! `--entrypoint /usr/local/bin/axon-count-receiver-supervisor`; the image's default entrypoint
//! stays the receiver itself.
//!
//! Usage: axon-count-receiver-supervisor <profile-sha256> <launch-id> <forwarder-listen>
//! The three arguments are pins known before any profile byte arrives: a SHA-256 digest, a
//! canonical random UUID and a loopback address. None is secret and none is profile content.
//!
//! Lifecycle, each stage bounded by one whole-startup deadline:
//!   1. bind the control socket in the verified private directory (mode 0700, owned by us);
//!   2. start the forwarder and require it to answer HTTP on its bound address;
//!   3. accept exactly one profile whose bytes match the pinned digest and launch (refusals are
//!      not counted); write it with create_new as mode 0600;
//!   4. start the receiver with an allowlisted environment and read its printed bound address;
//!   5. accept a readiness bearer whose digest matches the profile; require two readiness
//!      responses with the exact launch and profile digest and the same boot id;
//!   6. steady state until TERM (clean stop) or a child exits (failed stop).
//!
//! TERM is handled in every stage. Only our own child handles are signalled: TERM first, then KILL
//! after a bound. Both children are reaped before the process exits.
#[path = "../guest/protocol.rs"]
#[allow(dead_code)] // each binary uses only part of the shared framing
mod protocol;

use axon_object_commit::checksum::sha256_hex;
use protocol::{
    control_dir, is_digest, startup_bound, Kind, KILL_BOUND, PROFILE_NAME, RECEIVER_ENV,
    SOCKET_NAME, TERM_BOUND,
};
use reqwest::StatusCode;
use rustix::process::{geteuid, kill_process, Pid, Signal};
use serde_json::{json, Value};
use std::{
    fs,
    io::ErrorKind,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{ExitCode, ExitStatus, Stdio},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpStream, UnixListener, UnixStream},
    process::{Child, ChildStdout, Command},
    signal::unix::{signal, SignalKind},
    sync::{mpsc, oneshot, Semaphore},
    time::{sleep, sleep_until, timeout, timeout_at, Instant},
};

type Failure = Box<dyn std::error::Error + Send + Sync>;
type Outcome<T> = Result<T, Failure>;

const FORWARDER: &str = "axon-count-loopback";
const RECEIVER: &str = "axon-orders-revenue";
const MAX_CONNECTIONS: usize = 8;
const ACCEPT_QUEUE: usize = 8;

struct Pins {
    profile_sha: String,
    launch_id: String,
    forwarder: SocketAddr,
}

/// The children this process spawned. Only these handles are ever signalled.
#[derive(Default)]
struct Children {
    forwarder: Option<Child>,
    receiver: Option<Child>,
    receiver_stdout: Option<BufReader<ChildStdout>>,
}

/// One request from a control connection. The main loop owns all state and writes the reply.
struct Delivery {
    kind: Kind,
    body: Vec<u8>,
    reply: oneshot::Sender<Value>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("count receiver supervisor stopped: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Outcome<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let pins = parse_pins(&args)?;
    let dir = control_dir();
    prepare_dir(&dir)?;
    let socket = dir.join(SOCKET_NAME);
    let listener = UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))?;
    let (requests_tx, mut requests) = mpsc::channel(ACCEPT_QUEUE);
    let accept = tokio::spawn(accept_loop(listener, requests_tx));
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut children = Children::default();
    let until = Instant::now() + startup_bound();
    let outcome: Outcome<()> = tokio::select! {
        result = supervise(&pins, &dir, &mut children, &mut requests, until) => result,
        _ = terminate.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
    };
    accept.abort();
    let stopped = stop_children(&mut children).await;
    eprintln!("count receiver supervisor: children stopped: {stopped}");
    let _ = fs::remove_file(dir.join(PROFILE_NAME));
    let _ = fs::remove_file(&socket);
    outcome
}

fn parse_pins(args: &[String]) -> Outcome<Pins> {
    let [profile_sha, launch_id, forwarder] = args else {
        return Err(
            "usage: axon-count-receiver-supervisor <profile-sha256> <launch-id> <forwarder-listen>"
                .into(),
        );
    };
    if !is_digest(profile_sha) {
        return Err("profile sha256 must be 64 lowercase hex digits".into());
    }
    let launch_ok = uuid::Uuid::parse_str(launch_id).is_ok_and(|id| {
        id.get_version() == Some(uuid::Version::Random) && id.to_string() == launch_id.as_str()
    });
    if !launch_ok {
        return Err("launch id must be a canonical random UUID".into());
    }
    let forwarder: SocketAddr = forwarder.parse()?;
    if !forwarder.ip().is_loopback() || forwarder.port() == 0 {
        return Err("forwarder listen must be loopback with an explicit nonzero port".into());
    }
    Ok(Pins {
        profile_sha: profile_sha.clone(),
        launch_id: launch_id.clone(),
        forwarder,
    })
}

fn effective_uid() -> u32 {
    geteuid().as_raw()
}

/// The control directory must be ours, private and not a symlink. A missing directory is created
/// mode 0700; an existing one with any group or other bit is refused, never repaired.
fn prepare_dir(dir: &Path) -> Outcome<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if !meta.is_dir() || meta.uid() != effective_uid() || meta.mode() & 0o077 != 0 {
                return Err("control directory must be an owned directory with mode 0700".into());
            }
            Ok(())
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            fs::DirBuilder::new().mode(0o700).create(dir)?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

async fn accept_loop(listener: UnixListener, requests: mpsc::Sender<Delivery>) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let requests = requests.clone();
        tokio::spawn(async move {
            connection(stream, requests).await;
            drop(permit);
        });
    }
}

async fn connection(stream: UnixStream, requests: mpsc::Sender<Delivery>) {
    let mut reader = BufReader::new(stream);
    let reply = match timeout(CONNECTION_TIMEOUT, read_request(&mut reader)).await {
        Ok(Ok((kind, body))) => {
            let (reply_tx, reply_rx) = oneshot::channel();
            if requests
                .send(Delivery {
                    kind,
                    body,
                    reply: reply_tx,
                })
                .await
                .is_err()
            {
                return;
            }
            reply_rx.await.unwrap_or_else(|_| refused("CLOSED"))
        }
        Ok(Err(code)) => refused(code),
        Err(_) => refused("TIMEOUT"),
    };
    let mut stream = reader.into_inner();
    let mut line = reply.to_string();
    line.push('\n');
    let _ = stream.write_all(line.as_bytes()).await;
    let _ = stream.shutdown().await;
}

const CONNECTION_TIMEOUT: Duration = protocol::CONNECTION_BOUND;

async fn read_request(reader: &mut BufReader<UnixStream>) -> Result<(Kind, Vec<u8>), &'static str> {
    let mut header = Vec::with_capacity(protocol::HEADER_MAX_BYTES);
    loop {
        let byte = reader.read_u8().await.map_err(|_| "BAD_REQUEST")?;
        if byte == b'\n' {
            break;
        }
        if header.len() == protocol::HEADER_MAX_BYTES {
            return Err("BAD_REQUEST");
        }
        header.push(byte);
    }
    let kind = Kind::parse(&header).ok_or("BAD_REQUEST")?;
    let mut body = Vec::new();
    (&mut *reader)
        .take(kind.limit() + 1)
        .read_to_end(&mut body)
        .await
        .map_err(|_| "BAD_REQUEST")?;
    if body.len() as u64 > kind.limit() {
        return Err("TOO_LARGE");
    }
    Ok((kind, body))
}

fn refused(code: &str) -> Value {
    json!({"ok": false, "error": code})
}

/// A refusal: the stable code a caller matches, and the cause for diagnosis. The detail names a
/// transport error, a status or a field. It never carries a bearer, profile bytes or a secret.
struct Refusal {
    code: &'static str,
    detail: String,
}

impl Refusal {
    fn new(code: &'static str, detail: String) -> Self {
        Self { code, detail }
    }
}

impl From<&'static str> for Refusal {
    fn from(code: &'static str) -> Self {
        Self::new(code, String::new())
    }
}

fn refused_with(refusal: &Refusal) -> Value {
    if refusal.detail.is_empty() {
        refused(refusal.code)
    } else {
        json!({"ok": false, "error": refusal.code, "detail": refusal.detail})
    }
}

async fn supervise(
    pins: &Pins,
    dir: &Path,
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
    until: Instant,
) -> Outcome<()> {
    children.forwarder = Some(spawn_forwarder(&sibling(FORWARDER)?, pins.forwarder)?);
    forwarder_bound(pins.forwarder, children, until).await?;
    let profile = await_profile(pins, dir, children, requests, until).await?;
    spawn_receiver(
        children,
        &sibling(RECEIVER)?,
        &dir.join(PROFILE_NAME),
        &pins.profile_sha,
    )?;
    let address = receiver_address(children, until).await?;
    await_readiness(pins, children, requests, until, &profile, address).await?;
    steady_state(children, requests).await
}

fn sibling(name: &str) -> Outcome<PathBuf> {
    let exe = std::env::current_exe()?;
    let dir = exe
        .parent()
        .ok_or("the supervisor has no install directory")?;
    Ok(dir.join(name))
}

fn spawn_forwarder(path: &Path, listen: SocketAddr) -> Outcome<Child> {
    Ok(Command::new(path)
        .env_clear()
        .env("COUNT_STAGING_ENABLED", "1")
        .env("COUNT_LOOPBACK_LISTEN", listen.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?)
}

fn spawn_receiver(children: &mut Children, path: &Path, profile: &Path, sha: &str) -> Outcome<()> {
    let env: Vec<(&str, String)> = RECEIVER_ENV
        .iter()
        .filter_map(|key| std::env::var(key).ok().map(|value| (*key, value)))
        .collect();
    let mut child = Command::new(path)
        .arg("--authorized-handoff")
        .arg(profile)
        .arg(sha)
        .env_clear()
        .envs(env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    children.receiver_stdout = child.stdout.take().map(BufReader::new);
    children.receiver = Some(child);
    Ok(())
}

async fn child_exit(child: &mut Option<Child>) -> std::io::Result<ExitStatus> {
    match child {
        Some(child) => child.wait().await,
        None => std::future::pending().await,
    }
}

fn exit_failure(name: &str, status: std::io::Result<ExitStatus>) -> Failure {
    match status {
        Ok(status) => format!("{name} exited: {status}").into(),
        Err(error) => format!("{name} wait failed: {error}").into(),
    }
}

async fn deadline(until: Option<Instant>) {
    match until {
        Some(until) => sleep_until(until).await,
        None => std::future::pending().await,
    }
}

/// The forwarder must be bound and answering HTTP before anything else is accepted. A GET to a
/// path the forwarder does not serve gets its own `404 not_found`, which proves the bound socket
/// is the forwarder's.
async fn forwarder_bound(
    listen: SocketAddr,
    children: &mut Children,
    until: Instant,
) -> Outcome<()> {
    loop {
        if let Some(child) = children.forwarder.as_mut() {
            if let Some(status) = child.try_wait()? {
                return Err(format!("forwarder exited before binding: {status}").into());
            }
        }
        if forwarder_answers(listen).await {
            return Ok(());
        }
        if Instant::now() >= until {
            return Err("forwarder did not bind before the startup deadline".into());
        }
        sleep(Duration::from_millis(50)).await;
    }
}

async fn forwarder_answers(listen: SocketAddr) -> bool {
    let Ok(Ok(mut stream)) = timeout(Duration::from_millis(500), TcpStream::connect(listen)).await
    else {
        return false;
    };
    let request =
        b"GET /count-receiver-probe HTTP/1.1\r\nHost: forwarder.probe\r\nConnection: close\r\n\r\n";
    if stream.write_all(request).await.is_err() {
        return false;
    }
    let mut reply = vec![0u8; 512];
    let Ok(Ok(read)) = timeout(Duration::from_millis(500), stream.read(&mut reply)).await else {
        return false;
    };
    let text = String::from_utf8_lossy(&reply[..read]);
    text.starts_with("HTTP/1.1 404") && text.contains("not_found")
}

/// Waits for `next_request`'s next event: a control request, a child exit or the deadline.
async fn next_request(
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
    until: Option<Instant>,
) -> Outcome<Delivery> {
    tokio::select! {
        delivery = requests.recv() => delivery.ok_or_else(|| Failure::from("control channel closed")),
        status = child_exit(&mut children.forwarder) => Err(exit_failure("forwarder", status)),
        status = child_exit(&mut children.receiver) => Err(exit_failure("receiver", status)),
        _ = deadline(until) => Err(Failure::from("startup deadline exceeded")),
    }
}

async fn await_profile(
    pins: &Pins,
    dir: &Path,
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
    until: Instant,
) -> Outcome<Value> {
    loop {
        let delivery = next_request(children, requests, Some(until)).await?;
        match delivery.kind {
            Kind::Profile => match accept_profile(pins, dir, &delivery.body) {
                Ok(profile) => {
                    let _ = delivery
                        .reply
                        .send(json!({"ok": true, "state": "delivered"}));
                    return Ok(profile);
                }
                Err(code) => {
                    let _ = delivery.reply.send(refused(code));
                }
            },
            Kind::Readiness => {
                let _ = delivery.reply.send(refused("NOT_READY"));
            }
        }
    }
}

/// Exact-byte acceptance: the digest is compared to the pin before anything is parsed or written.
/// Only a first matching delivery reaches the disk; the profile is then the receiver's to validate.
fn accept_profile(pins: &Pins, dir: &Path, body: &[u8]) -> Result<Value, &'static str> {
    if sha256_hex(body) != pins.profile_sha {
        return Err("PROFILE_DIGEST_MISMATCH");
    }
    let profile: Value = serde_json::from_slice(body).map_err(|_| "PROFILE_INVALID")?;
    if profile["readiness"]["launch_id"].as_str() != Some(pins.launch_id.as_str()) {
        return Err("PROFILE_LAUNCH_MISMATCH");
    }
    let bearer_ok = profile["readiness"]["bearer_sha256"]
        .as_str()
        .is_some_and(is_digest);
    if !bearer_ok {
        return Err("PROFILE_INVALID");
    }
    write_profile(dir, body).map_err(|_| "PROFILE_WRITE_FAILED")?;
    Ok(profile)
}

/// Creates the profile with create_new (never replaces an existing file) at mode 0600 and checks
/// the result is our private regular file.
fn write_profile(dir: &Path, body: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let path = dir.join(PROFILE_NAME);
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    file.write_all(body)?;
    file.sync_all()?;
    let meta = fs::symlink_metadata(&path)?;
    if !meta.is_file() || meta.mode() & 0o777 != 0o600 || meta.uid() != effective_uid() {
        return Err(std::io::Error::other(
            "profile file is not a private regular file",
        ));
    }
    Ok(())
}

/// The receiver prints its bound loopback address as its first line; it is the authoritative
/// address for the readiness probe.
async fn receiver_address(children: &mut Children, until: Instant) -> Outcome<SocketAddr> {
    let stdout = children
        .receiver_stdout
        .as_mut()
        .ok_or("receiver stdout is missing")?;
    let mut line = String::new();
    let read = tokio::select! {
        read = timeout_at(until, stdout.read_line(&mut line)) => read,
        status = child_exit(&mut children.receiver) => return Err(exit_failure("receiver", status)),
    };
    match read {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => return Err(error.into()),
        Err(_) => {
            return Err(
                "receiver did not report its bound address before the startup deadline".into(),
            )
        }
    }
    let address: SocketAddr = line.trim().parse()?;
    if !address.ip().is_loopback() || address.port() == 0 {
        return Err("receiver reported a non-loopback bound address".into());
    }
    Ok(address)
}

async fn await_readiness(
    pins: &Pins,
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
    until: Instant,
    profile: &Value,
    address: SocketAddr,
) -> Outcome<()> {
    let expected = profile["readiness"]["bearer_sha256"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    loop {
        let delivery = next_request(children, requests, Some(until)).await?;
        let result = match delivery.kind {
            Kind::Profile => Err(Refusal::from("DUPLICATE_DELIVERY")),
            Kind::Readiness => readiness_probe(pins, address, &delivery.body, &expected).await,
        };
        match result {
            Ok(boot) => {
                let _ = delivery.reply.send(json!({
                    "ok": true,
                    "state": "ready",
                    "receiver": address.to_string(),
                    "launch_id": pins.launch_id,
                    "profile_sha256": pins.profile_sha,
                    "boot_id": boot["boot_id"],
                }));
                return Ok(());
            }
            Err(refusal) => {
                let _ = delivery.reply.send(refused_with(&refusal));
            }
        }
    }
}

async fn readiness_probe(
    pins: &Pins,
    address: SocketAddr,
    body: &[u8],
    expected_sha: &str,
) -> Result<Value, Refusal> {
    let bearer = std::str::from_utf8(body)
        .ok()
        .filter(|value| is_digest(value))
        .ok_or(Refusal::from("BAD_REQUEST"))?;
    if sha256_hex(bearer.as_bytes()) != expected_sha {
        return Err(Refusal::from("READINESS_BEARER_MISMATCH"));
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()
        .map_err(|error| Refusal::new("PROBE_FAILED", format!("client: {error}")))?;
    let first = readiness_once(&client, address, bearer, pins).await?;
    sleep(Duration::from_millis(250)).await;
    let second = readiness_once(&client, address, bearer, pins).await?;
    if first != second {
        return Err(Refusal::from("BOOT_UNSTABLE"));
    }
    Ok(first)
}

/// One readiness request. `NOT_READY` means no connection was accepted yet (a transport error): the
/// only retryable refusal. An answer the receiver gives (any non-200 status, a malformed body or a
/// mismatched field) is definitive and is not retried.
async fn readiness_once(
    client: &reqwest::Client,
    address: SocketAddr,
    bearer: &str,
    pins: &Pins,
) -> Result<Value, Refusal> {
    let response = client
        .post(format!("http://{address}/private/v1/count-readiness"))
        .bearer_auth(bearer)
        .json(&json!({"role": "coordinator", "launch_id": pins.launch_id}))
        .send()
        .await
        .map_err(|error| Refusal::new("NOT_READY", format!("transport: {error}")))?;
    if response.status() != StatusCode::OK {
        // The receiver answered, so these are its own refusals, not a race. 504 is its expiry
        // check (DeadlineExceeded); the rest are access, scope or shape refusals. None is retryable.
        let code = if response.status() == StatusCode::GATEWAY_TIMEOUT {
            "READINESS_DEADLINE"
        } else {
            "READINESS_REFUSED"
        };
        return Err(Refusal::new(
            code,
            format!("status {}", response.status().as_u16()),
        ));
    }
    let boot: Value = response
        .json()
        .await
        .map_err(|error| Refusal::new("READINESS_MALFORMED", format!("body: {error}")))?;
    let launch_ok = boot["launch"]["role"].as_str() == Some("coordinator")
        && boot["launch"]["launch_id"].as_str() == Some(pins.launch_id.as_str());
    let sha_ok = boot["profile_sha256"].as_str() == Some(pins.profile_sha.as_str());
    let boot_ok = boot["boot_id"]
        .as_str()
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
    if launch_ok && sha_ok && boot_ok {
        Ok(boot)
    } else {
        Err(Refusal::from("READINESS_MISMATCH"))
    }
}

async fn steady_state(
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
) -> Outcome<()> {
    loop {
        tokio::select! {
            delivery = requests.recv() => match delivery {
                Some(delivery) => {
                    let code = match delivery.kind {
                        Kind::Profile => "DUPLICATE_DELIVERY",
                        Kind::Readiness => "ALREADY_READY",
                    };
                    let _ = delivery.reply.send(refused(code));
                }
                None => return Err(Failure::from("control channel closed")),
            },
            status = child_exit(&mut children.forwarder) => return Err(exit_failure("forwarder", status)),
            status = child_exit(&mut children.receiver) => return Err(exit_failure("receiver", status)),
        }
    }
}

/// Sends SIGTERM to a child we spawned and still own (not yet reaped), then waits to the shared
/// deadline and SIGKILLs anything left. Each child is reaped; nothing outside `children` is touched.
/// Stops and reaps both children and describes how each ended, for the supervisor's own log.
async fn stop_children(children: &mut Children) -> String {
    for child in [children.forwarder.as_mut(), children.receiver.as_mut()]
        .into_iter()
        .flatten()
    {
        if matches!(child.try_wait(), Ok(None)) {
            terminate_child(child);
        }
    }
    let deadline = Instant::now() + TERM_BOUND;
    let (forwarder, receiver) = tokio::join!(
        reap(&mut children.forwarder, deadline),
        reap(&mut children.receiver, deadline)
    );
    format!("forwarder {forwarder}; receiver {receiver}")
}

fn terminate_child(child: &Child) {
    if let Some(pid) = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw)
    {
        let _ = kill_process(pid, Signal::TERM);
    }
}

/// Waits for one child to exit by the shared TERM deadline, then KILLs it and waits a bound.
/// Returns how it ended; the name never includes profile bytes or secrets.
async fn reap(slot: &mut Option<Child>, term_deadline: Instant) -> String {
    let Some(child) = slot.as_mut() else {
        return "was not started".into();
    };
    match timeout_at(term_deadline, child.wait()).await {
        Ok(Ok(status)) => status.to_string(),
        Ok(Err(error)) => format!("wait failed: {error}"),
        Err(_) => {
            let _ = child.start_kill();
            match timeout(KILL_BOUND, child.wait()).await {
                Ok(Ok(status)) => format!("{status} after KILL"),
                Ok(Err(error)) => format!("wait failed after KILL: {error}"),
                Err(_) => "did not exit after KILL".into(),
            }
        }
    }
}
