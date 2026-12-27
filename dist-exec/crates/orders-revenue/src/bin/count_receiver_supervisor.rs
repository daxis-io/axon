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
//! One monotonic startup deadline covers every stage, including each HTTP probe and the wait
//! between probes. Stages, in order:
//!   1. bind the control socket in the verified private directory (mode 0700, owned by us);
//!   2. start the forwarder and require it to answer HTTP on its bound address;
//!   3. accept exactly one profile whose bytes match the pinned digest and launch (refusals are
//!      not counted); create it with create_new as mode 0600, recording its identity first;
//!   4. start the receiver with an allowlisted environment and read its printed bound address;
//!   5. accept a readiness bearer whose digest matches the profile; require two readiness answers
//!      with the exact launch and profile digest and the same boot id. Both children must be alive
//!      before the probe is dispatched and again before ready is reported; a result that arrives
//!      after the deadline is refused and fails the supervisor;
//!   6. steady state until TERM (clean stop) or a child exits (failed stop).
//!
//! TERM is handled in every stage. Only our own child handles are signalled: TERM first, then KILL
//! after a bound. A clean stop is reported only when every owned child is confirmed reaped. The
//! profile and the socket are removed only if this launch created them and they are still the
//! same entries.
#[path = "../guest/protocol.rs"]
#[allow(dead_code)] // each binary uses only part of the shared framing
mod protocol;

use axon_object_commit::checksum::sha256_hex;
use protocol::{
    bounded_detail, control_dir, is_canonical_v4_uuid, is_digest, probe_delay, startup_bound, Kind,
    AUTHORITY_RECEIVER_ENV, KILL_BOUND, LEGACY_RECEIVER_ENV, PROFILE_NAME, SOCKET_NAME, TERM_BOUND,
};
use reqwest::StatusCode;
use rustix::process::{geteuid, kill_process, Pid, Signal};
use serde_json::{json, Value};
use std::{
    fs,
    io::{self, ErrorKind},
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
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
    time::{sleep_until, timeout, timeout_at, Instant},
};

type Failure = Box<dyn std::error::Error + Send + Sync>;
type Outcome<T> = Result<T, Failure>;

const FORWARDER: &str = "axon-count-loopback";
const RECEIVER: &str = "axon-orders-revenue";
const MAX_CONNECTIONS: usize = 8;
const ACCEPT_QUEUE: usize = 8;
/// One readiness request's own bound. The whole probe is also bounded by the startup deadline.
const PROBE_CAP: Duration = Duration::from_secs(3);
/// The wait between the two probes that must agree on the boot.
const PROBE_GAP: Duration = Duration::from_millis(250);
/// A readiness answer is one small JSON object; anything larger is malformed.
const MAX_READINESS_BODY: usize = 4096;
/// One forwarder HTTP probe's own bound. The startup deadline still applies to it.
const FORWARDER_PROBE_CAP: Duration = Duration::from_millis(500);

struct Pins {
    profile_sha: String,
    launch_id: String,
    forwarder: SocketAddr,
}

/// The profile this launch created, held by its own descriptor for the whole launch. The bytes are
/// zeroed through this descriptor at stop, so the step never looks up a pathname: whatever the name
/// refers to by then, this launch's bytes are overwritten, and nothing else is written.
#[derive(Debug)]
struct OwnedProfile {
    file: fs::File,
    len: u64,
}

/// The children this process spawned, and the profile this launch created.
#[derive(Default)]
struct Children {
    forwarder: Option<Child>,
    receiver: Option<Child>,
    receiver_stdout: Option<BufReader<ChildStdout>>,
    profile: Option<OwnedProfile>,
}

/// One request from a control connection. The main loop owns all state and writes the reply.
struct Delivery {
    kind: Kind,
    body: Vec<u8>,
    reply: oneshot::Sender<Value>,
}

/// A refusal: the stable code a caller matches, and a bounded cause for diagnosis. The detail names
/// a transport class, a status or a field; it never carries a bearer, profile bytes or a secret.
#[derive(Debug)]
struct Refusal {
    code: &'static str,
    /// For a deadline refusal, which deadline ended the launch: `receiver_expired` (the receiver's
    /// own 504 on the profile's expiry) or `startup_deadline` (this supervisor's bound). Empty
    /// otherwise.
    cause: &'static str,
    detail: String,
}

impl Refusal {
    fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            cause: "",
            detail: bounded_detail(&detail.into()),
        }
    }

    /// A deadline refusal (READINESS_DEADLINE) with its typed cause. Every deadline refusal is
    /// terminal for the launch: no later readiness can succeed.
    fn deadline(cause: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code: "READINESS_DEADLINE",
            cause,
            detail: bounded_detail(&detail.into()),
        }
    }
}

impl From<&'static str> for Refusal {
    fn from(code: &'static str) -> Self {
        Self {
            code,
            cause: "",
            detail: String::new(),
        }
    }
}

fn refused(code: &str) -> Value {
    json!({"ok": false, "error": code})
}

fn refused_with(refusal: &Refusal) -> Value {
    let mut reply = json!({"ok": false, "error": refusal.code});
    if !refusal.detail.is_empty() {
        reply["detail"] = json!(refusal.detail);
    }
    if !refusal.cause.is_empty() {
        reply["cause"] = json!(refusal.cause);
    }
    reply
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
    let until = Instant::now() + startup_bound();
    let dir = control_dir();
    prepare_dir(&dir)?;
    let socket = dir.join(SOCKET_NAME);
    let mut children = Children::default();
    let outcome = serve(&pins, &dir, &socket, until, &mut children).await;

    // Every owned child is stopped and reaped, even after a failure; the report aggregates them.
    let stopped = stop_children(&mut children).await;
    let mut failures = Vec::new();
    if let Err(error) = outcome {
        failures.push(error.to_string());
    }
    match stopped {
        Ok(report) => eprintln!("count receiver supervisor: children stopped: {report}"),
        Err(report) => failures.push(format!("owned children not all reaped: {report}")),
    }
    // Only after the receiver is reaped: zero this launch's profile bytes through its own descriptor.
    // No pathname is looked up or removed here, by design; the name and the socket are left as found.
    if let Some(mut profile) = children.profile.take() {
        if let Err(error) = scrub_profile(&mut profile) {
            failures.push(format!("profile bytes were not zeroed: {error}"));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; ").into())
    }
}

/// Binds the control socket and serves until a stop or a failure. A TERM or interrupt is a clean
/// stop; `biased` makes a pending TERM win over any stage's progress.
async fn serve(
    pins: &Pins,
    dir: &Path,
    socket: &Path,
    until: Instant,
    children: &mut Children,
) -> Outcome<()> {
    // `bind` never replaces an existing entry; the socket is inert once the listener is closed. It is
    // reachable only through the 0700 control directory, so no pathname mode change is made here.
    let listener = UnixListener::bind(socket)?;
    let (requests_tx, mut requests) = mpsc::channel(ACCEPT_QUEUE);
    let accept = tokio::spawn(accept_loop(listener, requests_tx));
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let outcome = tokio::select! {
        biased;
        _ = terminate.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        result = supervise(pins, dir, children, &mut requests, until) => result,
    };
    accept.abort();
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
    // The receiver's own rule: RFC 4122 variant, version 4, canonical text.
    let launch_ok = is_canonical_v4_uuid(launch_id);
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
            // A launch needs fresh storage. An entry already here is a pre-existing artifact: the
            // launch refuses and touches nothing, so nothing is ever deleted or replaced.
            if fs::read_dir(dir)?.next().is_some() {
                return Err(
                    "control directory is not fresh: a launch needs an empty control directory; nothing in it was touched"
                        .into(),
                );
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
    let reply = match timeout(protocol::CONNECTION_BOUND, read_request(&mut reader)).await {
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

async fn supervise(
    pins: &Pins,
    dir: &Path,
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
    until: Instant,
) -> Outcome<()> {
    let authority_admission = match std::env::var("COUNT_AUTHORITY_ADMISSION").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("0") => false,
        Ok("1") => true,
        _ => return Err("invalid COUNT authority admission opt-in".into()),
    };
    children.forwarder = Some(spawn_forwarder(
        &sibling(FORWARDER)?,
        pins.forwarder,
        authority_admission,
    )?);
    forwarder_bound(pins.forwarder, children, until).await?;
    let profile = await_profile(pins, dir, children, requests, until).await?;
    spawn_receiver(
        children,
        &sibling(RECEIVER)?,
        &dir.join(PROFILE_NAME),
        pins,
        authority_admission,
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

fn spawn_forwarder(path: &Path, listen: SocketAddr, authority_admission: bool) -> Outcome<Child> {
    Ok(Command::new(path)
        .env_clear()
        .env("COUNT_STAGING_ENABLED", "1")
        .env(
            "COUNT_AUTHORITY_ADMISSION",
            if authority_admission { "1" } else { "0" },
        )
        .env("COUNT_LOOPBACK_LISTEN", listen.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?)
}

fn spawn_receiver(
    children: &mut Children,
    path: &Path,
    profile: &Path,
    pins: &Pins,
    authority_admission: bool,
) -> Outcome<()> {
    let allowed = if authority_admission {
        AUTHORITY_RECEIVER_ENV
    } else {
        LEGACY_RECEIVER_ENV
    };
    let env = allowed
        .iter()
        .filter_map(|key| std::env::var(key).ok().map(|value| (*key, value)));
    let mut child = Command::new(path)
        .arg("--authorized-handoff")
        .arg(profile)
        .arg(&pins.profile_sha)
        .env_clear()
        .envs(env)
        .env(
            "COUNT_AUTHORITY_ADMISSION",
            if authority_admission { "1" } else { "0" },
        )
        .env("COUNT_LOOPBACK_LISTEN", pins.forwarder.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    children.receiver_stdout = child.stdout.take().map(BufReader::new);
    children.receiver = Some(child);
    Ok(())
}

async fn child_exit(child: &mut Option<Child>) -> io::Result<ExitStatus> {
    match child {
        Some(child) => child.wait().await,
        None => std::future::pending().await,
    }
}

fn exit_failure(name: &str, status: io::Result<ExitStatus>) -> Failure {
    match status {
        Ok(status) => format!("{name} exited: {status}").into(),
        Err(error) => format!("{name} wait failed: {error}").into(),
    }
}

/// Fails if either owned child has already exited. Checked before every dispatch and before every
/// report of readiness; a child that died mid-probe means no ready.
fn ensure_alive(children: &mut Children) -> Outcome<()> {
    if let Some(child) = children.forwarder.as_mut() {
        if let Some(status) = child.try_wait()? {
            return Err(format!("forwarder exited: {status}").into());
        }
    }
    if let Some(child) = children.receiver.as_mut() {
        if let Some(status) = child.try_wait()? {
            return Err(format!("receiver exited: {status}").into());
        }
    }
    Ok(())
}

/// The forwarder must be bound and answering HTTP before anything else is accepted. A GET to a
/// path the forwarder does not serve gets its own `404 not_found`, which proves the bound socket is
/// the forwarder's. The probe is bounded by the startup deadline, not only by its own timeout.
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
        match timeout_at(until, forwarder_answers(listen)).await {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(_) => return Err("forwarder did not bind before the startup deadline".into()),
        }
        sleep_until((Instant::now() + Duration::from_millis(50)).min(until)).await;
    }
}

async fn forwarder_answers(listen: SocketAddr) -> bool {
    let Ok(Ok(mut stream)) = timeout(FORWARDER_PROBE_CAP, TcpStream::connect(listen)).await else {
        return false;
    };
    let request =
        b"GET /count-receiver-probe HTTP/1.1\r\nHost: forwarder.probe\r\nConnection: close\r\n\r\n";
    if stream.write_all(request).await.is_err() {
        return false;
    }
    let mut reply = vec![0u8; 512];
    let Ok(Ok(read)) = timeout(FORWARDER_PROBE_CAP, stream.read(&mut reply)).await else {
        return false;
    };
    let text = String::from_utf8_lossy(&reply[..read]);
    text.starts_with("HTTP/1.1 404") && text.contains("not_found")
}

/// The next event: a control request, a child exit, or the startup deadline.
async fn next_request(
    children: &mut Children,
    requests: &mut mpsc::Receiver<Delivery>,
    until: Instant,
) -> Outcome<Delivery> {
    tokio::select! {
        delivery = requests.recv() => delivery.ok_or_else(|| Failure::from("control channel closed")),
        status = child_exit(&mut children.forwarder) => Err(exit_failure("forwarder", status)),
        status = child_exit(&mut children.receiver) => Err(exit_failure("receiver", status)),
        _ = sleep_until(until) => Err(Failure::from("startup deadline exceeded")),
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
        let delivery = next_request(children, requests, until).await?;
        match delivery.kind {
            Kind::Profile => match accept_profile(pins, dir, &delivery.body, children) {
                Ok(Ok(profile)) => {
                    let _ = delivery
                        .reply
                        .send(json!({"ok": true, "state": "delivered"}));
                    return Ok(profile);
                }
                Ok(Err(refusal)) => {
                    let _ = delivery.reply.send(refused_with(&refusal));
                }
                // Terminal: the descriptor is held, so no further delivery is considered. The stage
                // fails, and the common shutdown zeroes the held bytes.
                Err(failure) => {
                    let _ = delivery.reply.send(refused_with(&Refusal::new(
                        "PROFILE_WRITE_FAILED",
                        failure.to_string(),
                    )));
                    return Err(failure);
                }
            },
            Kind::Readiness => {
                let _ = delivery.reply.send(refused("NOT_STARTED"));
            }
        }
    }
}

/// Exact-byte acceptance: the digest is compared to the pin before anything is parsed or written.
/// Outer error: a failure after this launch acquired its profile descriptor. It is terminal: the launch
/// ends and the common shutdown zeroes the held bytes. Inner error: a refusal before anything was held,
/// which leaves the launch waiting and creates nothing.
fn accept_profile(
    pins: &Pins,
    dir: &Path,
    body: &[u8],
    children: &mut Children,
) -> Outcome<Result<Value, Refusal>> {
    // Once a profile is held, no other profile is considered at all.
    if children.profile.is_some() {
        return Ok(Err(Refusal::from("PROFILE_HELD")));
    }
    if sha256_hex(body) != pins.profile_sha {
        return Ok(Err(Refusal::from("PROFILE_DIGEST_MISMATCH")));
    }
    let profile: Value = match serde_json::from_slice(body) {
        Ok(value) => value,
        Err(_) => return Ok(Err(Refusal::from("PROFILE_INVALID"))),
    };
    if profile["readiness"]["launch_id"].as_str() != Some(pins.launch_id.as_str()) {
        return Ok(Err(Refusal::from("PROFILE_LAUNCH_MISMATCH")));
    }
    let bearer_ok = profile["readiness"]["bearer_sha256"]
        .as_str()
        .is_some_and(is_digest);
    if !bearer_ok {
        return Ok(Err(Refusal::from("PROFILE_INVALID")));
    }
    if let Err(error) = write_profile(dir, body, &mut children.profile) {
        if children.profile.is_some() {
            return Err(format!(
                "the profile write failed after its descriptor was held ({:?}); the launch ends and its bytes are zeroed",
                error.kind()
            )
            .into());
        }
        return Ok(Err(Refusal::new(
            "PROFILE_WRITE_FAILED",
            format!("{:?}", error.kind()),
        )));
    }
    Ok(Ok(profile))
}

/// Creates the profile with create_new, so an existing entry is never replaced, at mode 0600. The
/// descriptor is what this launch keeps, for its whole life; the bytes are written through it.
fn create_profile(dir: &Path, len: u64) -> io::Result<OwnedProfile> {
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.join(PROFILE_NAME))?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.mode() & 0o777 != 0o600 || meta.uid() != effective_uid() {
        return Err(io::Error::other(
            "the profile is not our private regular file",
        ));
    }
    Ok(OwnedProfile { file, len })
}

/// Creates the profile, holds its descriptor, and writes the bytes through it. The descriptor is
/// retained in `slot` before the first byte is written, and it is never replaced or dropped: a call
/// while one is held is refused before anything is created, so a later attempt cannot discard the
/// bytes of an earlier partial write. `write` is the byte writer; production uses `write_all`, and a
/// test injects a partial writer.
fn write_profile_with(
    dir: &Path,
    body: &[u8],
    slot: &mut Option<OwnedProfile>,
    write: impl FnOnce(&mut fs::File, &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    if slot.is_some() {
        return Err(io::Error::other(
            "this launch already holds its profile; nothing is created or written again",
        ));
    }
    *slot = Some(create_profile(dir, body.len() as u64)?);
    let Some(profile) = slot.as_mut() else {
        return Err(io::Error::other("the profile descriptor was not retained"));
    };
    write(&mut profile.file, body)?;
    profile.file.sync_all()
}

fn write_profile(dir: &Path, body: &[u8], slot: &mut Option<OwnedProfile>) -> io::Result<()> {
    use std::io::Write as _;
    write_profile_with(dir, body, slot, |file, bytes| file.write_all(bytes))
}

/// Overwrites this launch's profile bytes with zeros through the descriptor it holds, then sets the
/// length to the one it wrote. No pathname is involved, so the name may refer to anything by now and
/// nothing else is written.
fn scrub_profile(profile: &mut OwnedProfile) -> io::Result<()> {
    use std::io::{Seek as _, SeekFrom, Write as _};
    let zeros = vec![0u8; usize::try_from(profile.len).map_err(io::Error::other)?];
    profile.file.seek(SeekFrom::Start(0))?;
    profile.file.write_all(&zeros)?;
    profile.file.set_len(profile.len)?;
    profile.file.sync_all()
}

/// The receiver prints its bound loopback address as its first line; it is the authoritative
/// address for the readiness probe. The read is bounded by the startup deadline.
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
        let delivery = next_request(children, requests, until).await?;
        let decision = match delivery.kind {
            Kind::Profile => Decision::Refuse(Refusal::from("DUPLICATE_DELIVERY")),
            Kind::Readiness => {
                match dispatch_readiness(pins, children, address, &delivery.body, &expected, until)
                    .await
                {
                    Ok(decision) => decision,
                    // A child failure ends the stage with a structured refusal to the requester.
                    Err(failure) => {
                        let _ = delivery.reply.send(refused_with(&Refusal::new(
                            "SUPERVISOR_FAILED",
                            failure.to_string(),
                        )));
                        return Err(failure);
                    }
                }
            }
        };
        match decision {
            Decision::Ready(boot) => {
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
            Decision::Refuse(refusal) => {
                let _ = delivery.reply.send(refused_with(&refusal));
            }
            // A deadline ends the launch: the requester gets the typed refusal, and the stage fails.
            Decision::Terminal(refusal) => {
                let _ = delivery.reply.send(refused_with(&refusal));
                return Err(format!(
                    "the readiness deadline ended the launch ({})",
                    refusal.cause
                )
                .into());
            }
        }
    }
}

/// What a readiness request does to the launch. `Ready` is the only success. `Refuse` answers the
/// request and keeps the launch waiting. `Terminal` answers the request and ends the launch: a
/// deadline cannot be undone by a later request.
#[derive(Debug)]
enum Decision {
    Ready(Value),
    Refuse(Refusal),
    Terminal(Refusal),
}

/// The pure cutoff. `late` is whether the startup deadline had passed when the probe finished. Any
/// answer after the deadline is refused, never reported ready, and is terminal; a deadline refusal
/// is terminal too, as is the receiver's own expiry (504). Everything else is a refusal that keeps
/// the launch waiting until the deadline.
fn judge(answer: Result<Value, Refusal>, late: bool) -> Decision {
    match answer {
        // A deadline refusal already names its cause; it is kept as the probe reported it.
        Err(refusal) if refusal.code == "READINESS_DEADLINE" => Decision::Terminal(refusal),
        _ if late => Decision::Terminal(Refusal::deadline(
            "startup_deadline",
            "an answer arrived after the startup deadline; it is refused",
        )),
        Ok(boot) => Decision::Ready(boot),
        Err(refusal) => Decision::Refuse(refusal),
    }
}

/// One readiness dispatch. The outer error is a supervisor failure (a child exited); the decision is
/// the typed result of the probe, judged once against the deadline.
async fn dispatch_readiness(
    pins: &Pins,
    children: &mut Children,
    address: SocketAddr,
    body: &[u8],
    expected: &str,
    until: Instant,
) -> Outcome<Decision> {
    ensure_alive(children)?;
    if Instant::now() >= until {
        return Ok(Decision::Terminal(Refusal::deadline(
            "startup_deadline",
            "startup deadline reached before readiness was dispatched",
        )));
    }
    let answer = readiness_probe(pins, address, body, expected, until).await;
    ensure_alive(children)?;
    Ok(judge(answer, Instant::now() >= until))
}

async fn readiness_probe(
    pins: &Pins,
    address: SocketAddr,
    body: &[u8],
    expected_sha: &str,
    until: Instant,
) -> Result<Value, Refusal> {
    let bearer = std::str::from_utf8(body)
        .ok()
        .filter(|value| is_digest(value))
        .ok_or_else(|| Refusal::from("BAD_REQUEST"))?;
    if sha256_hex(bearer.as_bytes()) != expected_sha {
        return Err(Refusal::from("READINESS_BEARER_MISMATCH"));
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| Refusal::new("PROBE_FAILED", "client could not be built"))?;
    let first = readiness_call(&client, address, bearer, pins, until).await?;
    // The wait between probes is part of the one startup budget.
    sleep_until((Instant::now() + PROBE_GAP).min(until)).await;
    if Instant::now() >= until {
        return Err(Refusal::deadline(
            "startup_deadline",
            "startup deadline reached between probes",
        ));
    }
    let second = readiness_call(&client, address, bearer, pins, until).await?;
    if first != second {
        return Err(Refusal::from("BOOT_UNSTABLE"));
    }
    Ok(first)
}

/// One probe, bounded by its own cap and by the startup deadline, whichever comes first.
async fn readiness_call(
    client: &reqwest::Client,
    address: SocketAddr,
    bearer: &str,
    pins: &Pins,
    until: Instant,
) -> Result<Value, Refusal> {
    let cap = (Instant::now() + PROBE_CAP).min(until);
    match timeout_at(cap, readiness_once(client, address, bearer, pins)).await {
        Ok(answer) => answer,
        Err(_) if Instant::now() >= until => Err(Refusal::deadline(
            "startup_deadline",
            "startup deadline reached during a probe",
        )),
        Err(_) => Err(Refusal::new(
            "READINESS_TIMEOUT",
            "no answer within the probe bound",
        )),
    }
}

/// One readiness request. The classes are exact:
///   NOT_READY          no connection was accepted yet (a connect failure, before any request):
///                      the only retryable refusal;
///   READINESS_TIMEOUT  the request was sent and no answer came in time;
///   READINESS_TRANSPORT the request could not be sent or its answer could not be read;
///   READINESS_DEADLINE the receiver's own 504 (its expiry check);
///   READINESS_REFUSED  any other status the receiver gave;
///   READINESS_MALFORMED an answer that is not the readiness object;
///   READINESS_MISMATCH a readiness object whose fields are not the pinned ones.
async fn readiness_once(
    client: &reqwest::Client,
    address: SocketAddr,
    bearer: &str,
    pins: &Pins,
) -> Result<Value, Refusal> {
    let delay = probe_delay();
    if !delay.is_zero() {
        sleep_until(Instant::now() + delay).await;
    }
    let response = client
        .post(format!("http://{address}/private/v1/count-readiness"))
        .bearer_auth(bearer)
        .json(&json!({"role": "coordinator", "launch_id": pins.launch_id}))
        .send()
        .await
        .map_err(|error| {
            if error.is_timeout() {
                Refusal::new("READINESS_TIMEOUT", "no answer within the probe bound")
            } else if error.is_connect() {
                Refusal::new("NOT_READY", "no connection accepted yet")
            } else {
                Refusal::new("READINESS_TRANSPORT", "the request was not delivered")
            }
        })?;
    let status = response.status();
    if status != StatusCode::OK {
        // The receiver's own 504 is its expiry check on the profile's deadline: a typed, terminal
        // refusal. Any other status is a refusal that keeps the launch waiting.
        if status == StatusCode::GATEWAY_TIMEOUT {
            return Err(Refusal::deadline("receiver_expired", "status 504"));
        }
        return Err(Refusal::new(
            "READINESS_REFUSED",
            format!("status {}", status.as_u16()),
        ));
    }
    let body = bounded_body(response).await?;
    let boot: Value = serde_json::from_slice(&body)
        .map_err(|_| Refusal::new("READINESS_MALFORMED", "the answer is not a JSON object"))?;
    let launch_ok = boot["launch"]["role"].as_str() == Some("coordinator")
        && boot["launch"]["launch_id"].as_str() == Some(pins.launch_id.as_str());
    let sha_ok = boot["profile_sha256"].as_str() == Some(pins.profile_sha.as_str());
    let boot_ok = boot["boot_id"].as_str().is_some_and(is_canonical_v4_uuid);
    if launch_ok && sha_ok && boot_ok {
        Ok(boot)
    } else {
        Err(Refusal::from("READINESS_MISMATCH"))
    }
}

/// Reads an answer body up to its bound. A longer body is malformed, not read further.
async fn bounded_body(mut response: reqwest::Response) -> Result<Vec<u8>, Refusal> {
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                if body.len() + chunk.len() > MAX_READINESS_BODY {
                    return Err(Refusal::new(
                        "READINESS_MALFORMED",
                        "the answer exceeds its bound",
                    ));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(None) => return Ok(body),
            Err(_) => {
                return Err(Refusal::new(
                    "READINESS_TRANSPORT",
                    "the answer could not be read",
                ))
            }
        }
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

/// How one owned child's wait ended.
enum Wait {
    Exited(io::Result<ExitStatus>),
    TimedOut,
}

/// Classifies how one child ended. Success only when the child is confirmed reaped. A failed wait,
/// or a child still present after KILL, is an error with its reason; nothing here is log-only.
fn settle(term: Wait, kill: Option<Wait>) -> Result<String, String> {
    match (term, kill) {
        (Wait::Exited(Ok(status)), _) => Ok(status.to_string()),
        (Wait::Exited(Err(error)), _) => Err(format!("wait failed: {error}")),
        (Wait::TimedOut, Some(Wait::Exited(Ok(status)))) => Ok(format!("{status} after KILL")),
        (Wait::TimedOut, Some(Wait::Exited(Err(error)))) => {
            Err(format!("wait failed after KILL: {error}"))
        }
        (Wait::TimedOut, _) => Err("not reaped: still present after KILL".into()),
    }
}

/// Combines the two children's results: a clean stop needs both reaped, and every error is kept.
fn aggregate(
    forwarder: Result<String, String>,
    receiver: Result<String, String>,
) -> Result<String, String> {
    match (forwarder, receiver) {
        (Ok(forwarder), Ok(receiver)) => Ok(format!("forwarder {forwarder}; receiver {receiver}")),
        (forwarder, receiver) => Err(format!(
            "forwarder {}; receiver {}",
            describe(forwarder),
            describe(receiver)
        )),
    }
}

fn describe(result: Result<String, String>) -> String {
    match result {
        Ok(text) => text,
        Err(reason) => format!("NOT CONFIRMED ({reason})"),
    }
}

/// Stops and reaps both children. TERM goes to each still-running owned child; both are awaited to
/// one shared deadline, then KILL goes to any left. Each child is reported; a failure of one never
/// stops the other's cleanup.
async fn stop_children(children: &mut Children) -> Result<String, String> {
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
    aggregate(forwarder, receiver)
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
async fn reap(slot: &mut Option<Child>, term_deadline: Instant) -> Result<String, String> {
    let Some(child) = slot.as_mut() else {
        return Ok("was not started".into());
    };
    let term = match timeout_at(term_deadline, child.wait()).await {
        Ok(result) => Wait::Exited(result),
        Err(_) => Wait::TimedOut,
    };
    if !matches!(term, Wait::TimedOut) {
        return settle(term, None);
    }
    // A failed kill is not silent: if the child then survives, the wait below reports it.
    let _ = child.start_kill();
    let kill = match timeout(KILL_BOUND, child.wait()).await {
        Ok(result) => Wait::Exited(result),
        Err(_) => Wait::TimedOut,
    };
    settle(Wait::TimedOut, Some(kill))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;
    use std::os::unix::process::ExitStatusExt;

    fn status(raw: i32) -> ExitStatus {
        ExitStatus::from_raw(raw)
    }

    #[test]
    fn a_reaped_child_is_a_clean_stop_and_a_failed_wait_is_not() {
        assert!(settle(Wait::Exited(Ok(status(15))), None).is_ok());
        let failed = settle(Wait::Exited(Err(io::Error::other("boom"))), None);
        assert!(failed.is_err_and(|reason| reason.contains("wait failed: boom")));
    }

    #[test]
    fn a_child_reaped_only_after_kill_is_reported_as_such() {
        let after_kill = settle(Wait::TimedOut, Some(Wait::Exited(Ok(status(9)))));
        assert!(after_kill.is_ok_and(|text| text.contains("after KILL")));
        let kill_failed = settle(
            Wait::TimedOut,
            Some(Wait::Exited(Err(io::Error::other("no child")))),
        );
        assert!(kill_failed.is_err_and(|reason| reason.contains("after KILL")));
    }

    #[test]
    fn a_child_still_present_after_kill_is_never_a_clean_stop() {
        let survived = settle(Wait::TimedOut, Some(Wait::TimedOut));
        assert!(survived.is_err_and(|reason| reason.contains("not reaped")));
    }

    #[test]
    fn one_unreaped_sibling_fails_the_stop_and_keeps_the_other_report() {
        let stopped = aggregate(Ok("signal 15".into()), Err("still present".into()));
        let reason = stopped.expect_err("a surviving child must fail the stop");
        assert!(reason.contains("forwarder signal 15"));
        assert!(reason.contains("NOT CONFIRMED (still present)"));
        assert!(aggregate(Ok("a".into()), Ok("b".into())).is_ok());
    }

    /// The launch pin follows the receiver's rule: a version-4 id with a non-RFC variant is refused at
    /// the pin, before any child starts; a standard generated v4 is accepted.
    #[test]
    fn the_launch_pin_requires_the_rfc_variant_as_well_as_version_4() {
        let sha = "a".repeat(64);
        let forwarder = "127.0.0.1:18080".to_string();
        let non_rfc = "1b9d6bcd-bbfd-4b2d-1b5d-ab8dfbbd4bed".to_string();
        assert!(parse_pins(&[sha.clone(), non_rfc, forwarder.clone()]).is_err());
        assert!(parse_pins(&[sha, uuid::Uuid::new_v4().to_string(), forwarder]).is_ok());
    }

    fn boot() -> Value {
        json!({"boot_id": "00000000-0000-4000-8000-000000000000"})
    }

    /// The cutoff, decided without any clock: a ready that is judged after the deadline is refused
    /// and terminal, and so is any late answer. Only an on-time ready is a success.
    #[test]
    fn a_ready_judged_after_the_deadline_is_refused_not_reported() {
        assert!(matches!(judge(Ok(boot()), false), Decision::Ready(_)));
        match judge(Ok(boot()), true) {
            Decision::Terminal(refusal) => {
                assert_eq!(refusal.code, "READINESS_DEADLINE");
                assert_eq!(refusal.cause, "startup_deadline");
            }
            other => panic!("a late ready must be terminal, got {other:?}"),
        }
        match judge(Err(Refusal::new("READINESS_REFUSED", "status 503")), true) {
            Decision::Terminal(refusal) => assert_eq!(refusal.cause, "startup_deadline"),
            other => panic!("a late refusal must be terminal, got {other:?}"),
        }
    }

    #[test]
    fn the_receivers_expiry_is_terminal_and_a_transport_refusal_is_not() {
        match judge(
            Err(Refusal::deadline("receiver_expired", "status 504")),
            false,
        ) {
            Decision::Terminal(refusal) => {
                assert_eq!(refusal.code, "READINESS_DEADLINE");
                assert_eq!(refusal.cause, "receiver_expired");
            }
            other => panic!("a 504 must be terminal, got {other:?}"),
        }
        assert!(matches!(
            judge(
                Err(Refusal::new("NOT_READY", "no connection accepted yet")),
                false
            ),
            Decision::Refuse(_)
        ));
    }

    /// The bytes are zeroed through the launch's own descriptor. A hard link to the same inode shows
    /// that the scrub reached it, and the scrub uses no name at all.
    #[test]
    fn scrub_zeroes_this_launchs_bytes_through_its_descriptor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(PROFILE_NAME);
        let keep = dir.path().join("keep");
        let mut slot = None;
        write_profile(dir.path(), b"{\"secret\":1}", &mut slot).expect("write");
        fs::hard_link(&path, &keep).expect("a second name for the same inode");
        scrub_profile(slot.as_mut().expect("held")).expect("scrub");
        assert_eq!(fs::read(&path).expect("name"), vec![0u8; 12]);
        assert_eq!(fs::read(&keep).expect("link"), vec![0u8; 12]);
    }

    /// A replaced name is never written: the scrub reaches this launch's inode, which the launch still
    /// holds, and the entry that now bears the name keeps its own bytes.
    #[test]
    fn a_replaced_name_is_left_alone_and_this_launchs_inode_is_still_zeroed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(PROFILE_NAME);
        let keep = dir.path().join("keep");
        let mut slot = None;
        write_profile(dir.path(), b"{\"secret\":1}", &mut slot).expect("write");
        fs::hard_link(&path, &keep).expect("link");
        fs::write(dir.path().join("other"), b"OTHER").expect("other");
        fs::rename(dir.path().join("other"), &path).expect("replace the name");
        scrub_profile(slot.as_mut().expect("held")).expect("scrub");
        assert_eq!(fs::read(&path).expect("replacement"), b"OTHER");
        assert_eq!(fs::read(&keep).expect("our inode"), vec![0u8; 12]);
    }

    /// A pre-existing profile is refused by the create and is never held as this launch's.
    #[test]
    fn an_existing_profile_is_refused_and_never_held() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(PROFILE_NAME);
        fs::write(&path, b"PRE").expect("pre-existing");
        let mut slot = None;
        assert!(write_profile(dir.path(), b"{}", &mut slot).is_err());
        assert!(slot.is_none(), "a refused create must not be held as ours");
        assert_eq!(fs::read(&path).expect("kept"), b"PRE");
    }

    /// The reviewer's scenario, injected deterministically: the first write stores part of the bytes and
    /// fails. The descriptor is held, so the first partial bytes are never dropped. The name is then
    /// moved aside, and a second attempt is refused before it creates or writes anything, so no
    /// replacement descriptor can discard the first one. The first descriptor's bytes are zeroed.
    #[test]
    fn a_failed_partial_write_is_never_dropped_by_a_second_attempt() {
        use std::io::Write as _;
        let dir = tempdir_with_mode(0o700);
        let path = dir.path().join(PROFILE_NAME);
        let aside = dir.path().join("moved-aside");
        let mut slot = None;
        let first = write_profile_with(dir.path(), b"{\"secret\":1}", &mut slot, |file, bytes| {
            file.write_all(&bytes[..5])?;
            Err(io::Error::other("injected partial write"))
        });
        assert!(first.is_err(), "the injected failure must surface");
        assert!(
            slot.is_some(),
            "the descriptor is retained after the failed write"
        );

        fs::rename(&path, &aside).expect("the name moves aside");
        let mut second_writer_ran = false;
        let second = write_profile_with(dir.path(), b"{\"secret\":1}", &mut slot, |_, _| {
            second_writer_ran = true;
            Ok(())
        });
        assert!(
            second.is_err(),
            "a second attempt is refused while a profile is held"
        );
        assert!(!second_writer_ran, "the second attempt must not write");
        assert!(
            !path.exists(),
            "the second attempt must not create a new entry"
        );
        assert!(
            slot.is_some(),
            "the first descriptor must not be dropped or replaced"
        );

        scrub_profile(slot.as_mut().expect("held")).expect("scrub");
        assert_eq!(
            fs::read(&aside).expect("the first partial bytes"),
            vec![0u8; 12],
            "the first attempt's bytes are zeroed through the held descriptor"
        );
    }

    /// A partial write is still held and zeroed: the descriptor is held before the first byte, so the
    /// scrub covers whatever reached the disk.
    #[test]
    fn a_partial_write_is_held_and_zeroed() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(PROFILE_NAME);
        let mut profile = create_profile(dir.path(), 12).expect("create");
        profile.file.write_all(b"{\"half").expect("partial write");
        scrub_profile(&mut profile).expect("scrub");
        assert_eq!(fs::read(&path).expect("read"), vec![0u8; 12]);
    }

    /// A temporary directory with an exact mode. `tempfile::tempdir()` creates the directory with the
    /// process umask applied (0755 here), which `prepare_dir` refuses on purpose. So the fixture sets
    /// the mode after creation, where no umask applies, and never relies on the default.
    fn tempdir_with_mode(mode: u32) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(mode)).expect("mode");
        dir
    }

    /// A private, owned directory that holds an entry is refused by the freshness check, and the entry
    /// is left as it was. The mode is 0700, so the refusal can only come from freshness.
    #[test]
    fn a_non_fresh_control_directory_is_refused_and_untouched() {
        let dir = tempdir_with_mode(0o700);
        let stale = dir.path().join(PROFILE_NAME);
        fs::write(&stale, b"PRE").expect("stale entry");
        let refusal = prepare_dir(dir.path()).expect_err("a non-fresh directory is refused");
        assert!(refusal.to_string().contains("not fresh"), "{refusal}");
        assert_eq!(fs::read(&stale).expect("kept"), b"PRE");
    }

    /// A private, owned, empty directory is accepted.
    #[test]
    fn a_fresh_private_control_directory_is_accepted() {
        let dir = tempdir_with_mode(0o700);
        assert!(prepare_dir(dir.path()).is_ok());
    }

    /// A directory open to group or other is refused by its mode, and the mode is checked before the
    /// contents: the refusal names the mode, not freshness, and nothing in the directory is touched.
    #[test]
    fn a_control_directory_open_to_others_is_refused_by_mode_first() {
        let dir = tempdir_with_mode(0o755);
        let stale = dir.path().join(PROFILE_NAME);
        fs::write(&stale, b"PRE").expect("stale entry");
        let refusal = prepare_dir(dir.path()).expect_err("an open directory is refused");
        assert!(refusal.to_string().contains("mode 0700"), "{refusal}");
        assert!(!refusal.to_string().contains("not fresh"), "{refusal}");
        assert_eq!(fs::read(&stale).expect("kept"), b"PRE");
    }

    /// A missing control path is created by the launch as a private directory, and then accepted.
    #[test]
    fn a_missing_control_directory_is_created_private_and_accepted() {
        let root = tempdir_with_mode(0o700);
        let ctl = root.path().join("ctl");
        prepare_dir(&ctl).expect("created and accepted");
        let mode = fs::symlink_metadata(&ctl)
            .expect("the created directory")
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
    }
}
