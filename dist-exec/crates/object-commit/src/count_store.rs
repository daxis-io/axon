//! An opt-in, typed [`CommitStore`] client for the private scoped COUNT store Worker (#238:
//! `count-store.js`, entrypoints `CountCoordinatorStore` / `CountExecutorStore`). Feature `native`.
//!
//! This is a **component seam**, not a deployment: nothing in production constructs it yet, and it
//! is not an S3 client. There is no SigV4, no credential, no bucket, endpoint or profile selection
//! here. A [`CountStoreTransport`] carries typed [`CountRequest`]s to the one fixed, loopback, private
//! forwarder that the trusted caller runs in front of the Worker's named RPC binding; the forwarder
//! (not the request) pins the role, the root, the execution id and the buckets.
//!
//! What the client guarantees on its own, before any call:
//!
//! * keys must sit under the configured root and be plain `[A-Za-z0-9._=-]` segments (no escaping,
//!   no decoding: the Worker refuses anything else), at most 512 bytes relative and 1024 in full;
//! * bodies are at most [`MAX_BODY_BYTES`]; CAS ETags must be strong (32 lowercase hex digits);
//! * the executor role has no `put_if_match` and no `delete`, and `delete` only ever names the
//!   running marker `_ops/running/<id>`; such calls fail with [`StoreError::Failed`] and make no call;
//! * replies are bounded ([`MAX_REPLY_BYTES`]), strictly decoded, and checked against the request.
//!
//! Outcome translation is deliberately conservative. A write is **never retried here** and its
//! certainty is never invented:
//!
//! | Worker / transport result | `CommitStore` result |
//! |---|---|
//! | `created` | `PutIfAbsent::Created` |
//! | `duplicate`, `conflict` (strong ETag) | `PutIfAbsent::AlreadyExists(etag)` (callers read back and compare) |
//! | `swapped` | `PutIfMatch::Updated(etag)` |
//! | `stale` | `PutIfMatch::PreconditionFailed` |
//! | `stopped`, `stop_unknown`, `rejected` | `Failed` (the Worker made no write) |
//! | `unknown`, a lost/timed-out transport call, an impossible reply to a write | `Ambiguous` |
//! | `object_too_large` / body over `max_bytes` | `TooLarge` |
//! | a missing or weak ETag where one is needed | `Unsupported` (reads) / `Ambiguous` (after a write) |
//!
//! Known gaps against the existing trait are listed in the crate README section "Private COUNT
//! store client" and are surfaced as typed errors, never papered over: `list` is one page of at
//! most [`MAX_LIST`] objects with no cursor (a truncated page is `Failed`), listing carries no
//! modification time unless the Worker supplies `uploaded_ms` (otherwise `0`, which nothing in the
//! protocol reads), and `delete` is limited to the running marker.
use std::net::{IpAddr, SocketAddr};

use bytes::Bytes;
use futures::future::BoxFuture;
use serde::Deserialize;

use crate::store::{
    CommitStore, ETag, ListedObject, PutIfAbsent, PutIfMatch, StoreError, StoreFuture, StoredObject,
};

/// The largest body the Worker accepts or returns (`MAX_BODY_BYTES` in `count-store.js`).
pub const MAX_BODY_BYTES: usize = 256 * 1024;
/// The most objects one Worker `list` page returns (`MAX_LIST`).
pub const MAX_LIST: usize = 100;
/// The longest key relative to the root (`MAX_KEY_BYTES`).
pub const MAX_RELATIVE_KEY_BYTES: usize = 512;
/// The longest key with the root (`MAX_FULL_KEY_BYTES`, the contract's `MAX_KEY_BYTES_V3`).
pub const MAX_FULL_KEY_BYTES: usize = 1024;
/// The most bytes a wire reply may have: a hex-encoded maximum body plus framing. A list page is
/// far smaller. Transports must stop reading at this bound.
pub const MAX_REPLY_BYTES: usize = 2 * MAX_BODY_BYTES + 4096;
/// The fixed path the loopback forwarder serves. There is no other route.
pub const FORWARD_PATH: &str = "/v1/count-store";

const STOP_KEY: &str = "_ops/stop.json";
const RUNNING_DIR: &str = "_ops/running/";

/// Which Worker entrypoint the forwarder is bound to. The role is configuration of the forwarder;
/// the client uses it only to refuse verbs the role cannot have, without a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CountRole {
    Coordinator,
    Executor,
}

impl CountRole {
    fn name(self) -> &'static str {
        match self {
            CountRole::Coordinator => "coordinator",
            CountRole::Executor => "executor",
        }
    }
}

/// One typed Worker operation (no range reads, multipart, copy, prefix delete or overwrite).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CountRequest {
    Get {
        key: String,
    },
    Head {
        key: String,
    },
    List {
        prefix: String,
        limit: usize,
    },
    Create {
        key: String,
        body: Bytes,
    },
    Cas {
        key: String,
        body: Bytes,
        etag: String,
    },
    Remove {
        key: String,
    },
}

impl CountRequest {
    pub fn op(&self) -> &'static str {
        match self {
            CountRequest::Get { .. } => "get",
            CountRequest::Head { .. } => "head",
            CountRequest::List { .. } => "list",
            CountRequest::Create { .. } => "create",
            CountRequest::Cas { .. } => "cas",
            CountRequest::Remove { .. } => "remove",
        }
    }

    /// Whether the operation can change the store (never retried by the client).
    pub fn is_write(&self) -> bool {
        matches!(
            self,
            CountRequest::Create { .. } | CountRequest::Cas { .. } | CountRequest::Remove { .. }
        )
    }

    /// The wire form: `{"op":..,"args":{..}}` with bodies as lowercase hex (`body_hex`). The
    /// forwarder turns `body_hex` into the Worker's `Uint8Array` and passes `args` through
    /// unchanged otherwise, so any field the client did not mean is refused by the Worker.
    pub fn to_wire(&self) -> Vec<u8> {
        let args = match self {
            CountRequest::Get { key }
            | CountRequest::Head { key }
            | CountRequest::Remove { key } => {
                serde_json::json!({ "key": key })
            }
            CountRequest::List { prefix, limit } => {
                serde_json::json!({ "prefix": prefix, "limit": limit })
            }
            CountRequest::Create { key, body } => {
                serde_json::json!({ "key": key, "body_hex": hex_encode(body) })
            }
            CountRequest::Cas { key, body, etag } => {
                serde_json::json!({ "key": key, "body_hex": hex_encode(body), "etag": etag })
            }
        };
        serde_json::to_vec(&serde_json::json!({ "op": self.op(), "args": args }))
            .expect("a JSON value serializes")
    }
}

/// One object of a list page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CountListEntry {
    /// Relative to the Worker's root.
    pub key: String,
    pub etag: Option<String>,
    pub size: u64,
    /// Present only if the Worker reports it.
    pub uploaded_ms: Option<u64>,
}

/// The Worker's answer, decoded but not yet interpreted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CountReply {
    /// `get` (with `body`) or `head` (without).
    Object {
        etag: Option<String>,
        size: u64,
        body: Option<Bytes>,
    },
    Page {
        truncated: bool,
        objects: Vec<CountListEntry>,
    },
    Absent,
    Created {
        etag: Option<String>,
        size: u64,
    },
    Duplicate {
        etag: Option<String>,
    },
    Conflict {
        etag: Option<String>,
    },
    Swapped {
        etag: Option<String>,
        size: u64,
    },
    Stale,
    Removed,
    Stopped,
    StopUnknown,
    Unknown,
    Rejected {
        reason: String,
        size: Option<u64>,
    },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireReply {
    status: String,
    etag: Option<String>,
    size: Option<u64>,
    body: Option<String>,
    reason: Option<String>,
    truncated: Option<bool>,
    objects: Option<Vec<WireObject>>,
    attempted: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireObject {
    key: String,
    etag: Option<String>,
    size: u64,
    uploaded_ms: Option<u64>,
}

/// Why a wire reply could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("bad count-store reply: {0}")]
pub struct DecodeError(pub String);

impl CountReply {
    /// Strictly decodes the forwarder's reply to `op`. Unknown fields, unknown statuses, replies
    /// over [`MAX_REPLY_BYTES`] and malformed bodies are errors.
    pub fn from_wire(op: &str, bytes: &[u8]) -> Result<Self, DecodeError> {
        let bad = |m: &str| DecodeError(m.to_string());
        if bytes.len() > MAX_REPLY_BYTES {
            return Err(bad("reply over the bound"));
        }
        let wire: WireReply =
            serde_json::from_slice(bytes).map_err(|e| DecodeError(e.to_string()))?;
        let size = || wire.size.ok_or_else(|| bad("missing size"));
        let reply = match (op, wire.status.as_str()) {
            ("get", "ok") => {
                let body = hex_decode(wire.body.as_deref().ok_or_else(|| bad("missing body"))?)
                    .map_err(bad)?;
                CountReply::Object {
                    etag: wire.etag.clone(),
                    size: size()?,
                    body: Some(Bytes::from(body)),
                }
            }
            ("head", "ok") => CountReply::Object {
                etag: wire.etag.clone(),
                size: size()?,
                body: None,
            },
            ("list", "ok") => CountReply::Page {
                truncated: wire.truncated.ok_or_else(|| bad("missing truncated"))?,
                objects: wire
                    .objects
                    .as_deref()
                    .ok_or_else(|| bad("missing objects"))?
                    .iter()
                    .map(|o| CountListEntry {
                        key: o.key.clone(),
                        etag: o.etag.clone(),
                        size: o.size,
                        uploaded_ms: o.uploaded_ms,
                    })
                    .collect(),
            },
            ("get" | "head", "absent") => CountReply::Absent,
            ("create", "created") => CountReply::Created {
                etag: wire.etag.clone(),
                size: size()?,
            },
            ("create", "duplicate") => CountReply::Duplicate {
                etag: wire.etag.clone(),
            },
            ("create", "conflict") => CountReply::Conflict {
                etag: wire.etag.clone(),
            },
            ("cas", "swapped") => CountReply::Swapped {
                etag: wire.etag.clone(),
                size: size()?,
            },
            ("cas", "stale") => CountReply::Stale,
            ("remove", "removed") => CountReply::Removed,
            ("create" | "cas", "stopped") => CountReply::Stopped,
            ("create" | "cas", "stop_unknown") => CountReply::StopUnknown,
            (_, "unknown") if wire.attempted == Some(true) => CountReply::Unknown,
            (_, "rejected") => CountReply::Rejected {
                reason: wire
                    .reason
                    .clone()
                    .ok_or_else(|| bad("rejected without reason"))?,
                size: wire.size,
            },
            (op, status) => return Err(DecodeError(format!("status `{status}` for `{op}`"))),
        };
        if wire.body.is_some() && !matches!(reply, CountReply::Object { body: Some(_), .. }) {
            return Err(bad("unexpected body"));
        }
        Ok(reply)
    }
}

/// A transport call that produced no reply.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    /// The request was certainly never delivered (for example the connection was refused).
    #[error("not sent: {0}")]
    NotSent(String),
    /// The request may have been delivered: a timeout, a reset, an over-long or malformed reply.
    #[error("lost: {0}")]
    Lost(String),
}

/// Carries one typed request to the fixed loopback forwarder and returns its decoded reply.
///
/// Implementations must: never follow redirects, never read proxy environment, never retry, bound
/// every call with a deadline (a missed deadline is [`CallError::Lost`]), and stop reading a
/// reply at [`MAX_REPLY_BYTES`]. They must not choose a role, a bucket or a root.
pub trait CountStoreTransport: crate::store::MaybeSendSync {
    fn call<'a>(
        &'a self,
        request: &'a CountRequest,
    ) -> BoxFuture<'a, Result<CountReply, CallError>>;
}

/// A refused configuration.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("count-store config refused: {0}")]
pub struct ConfigError(pub String);

/// An explicitly loopback forwarder address: `http://<loopback IP literal>:<port>/v1/count-store`.
/// Host names (no DNS), non-loopback IPs, other schemes, userinfo, queries, fragments and any
/// other path are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoopbackEndpoint {
    addr: SocketAddr,
}

impl LoopbackEndpoint {
    pub fn parse(url: &str) -> Result<Self, ConfigError> {
        let bad = |m: &str| ConfigError(m.to_string());
        let rest = url
            .strip_prefix("http://")
            .ok_or_else(|| bad("only http://"))?;
        let (authority, path) = rest.split_once('/').ok_or_else(|| bad("no path"))?;
        if format!("/{path}") != FORWARD_PATH {
            return Err(bad("not the fixed forwarder path"));
        }
        let addr: SocketAddr = authority
            .parse()
            .map_err(|_| bad("host must be an IP literal with a port"))?;
        let loopback = match addr.ip() {
            IpAddr::V4(ip) => ip.is_loopback(),
            IpAddr::V6(ip) => ip.is_loopback(),
        };
        if !loopback || addr.port() == 0 {
            return Err(bad("not a loopback address with a port"));
        }
        Ok(Self { addr })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn url(&self) -> String {
        format!("http://{}{FORWARD_PATH}", self.addr)
    }
}

/// The `CommitStore` client over a [`CountStoreTransport`].
pub struct CountStoreClient<T> {
    transport: T,
    role: CountRole,
    root: String,
}

fn plain_segments(key: &str) -> bool {
    !key.is_empty()
        && key.split('/').all(|s| {
            !s.is_empty()
                && s != "."
                && s != ".."
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'=' | b'-'))
        })
}

fn strong_etag(etag: &str) -> bool {
    etag.len() == 32 && etag.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl<T: CountStoreTransport> CountStoreClient<T> {
    /// `root` is the Worker's pinned `COUNT_STORE_ROOT`: decoded plain segments with a trailing
    /// `/` (`OutputRootV3::object_prefix`).
    pub fn new(transport: T, role: CountRole, root: &str) -> Result<Self, ConfigError> {
        let trimmed = root.strip_suffix('/').unwrap_or("");
        if !root.ends_with('/') || !plain_segments(trimmed) || root.len() >= MAX_FULL_KEY_BYTES {
            return Err(ConfigError(
                "root must be plain decoded segments ending in `/`".into(),
            ));
        }
        Ok(Self {
            transport,
            role,
            root: root.to_string(),
        })
    }

    fn failed(&self, op: &'static str, key: &str, message: impl Into<String>) -> StoreError {
        StoreError::Failed {
            op,
            key: key.into(),
            message: message.into(),
        }
    }

    fn unsupported(&self, op: &'static str, message: impl Into<String>) -> StoreError {
        StoreError::Unsupported {
            op,
            backend: self.backend(),
            message: message.into(),
        }
    }

    fn ambiguous(&self, op: &'static str, key: &str, message: impl Into<String>) -> StoreError {
        StoreError::Ambiguous {
            op,
            key: key.into(),
            message: message.into(),
        }
    }

    /// The Worker-relative form of a full object key, or why it is refused (no call is made).
    fn relative(&self, op: &'static str, key: &str) -> Result<String, StoreError> {
        let rel = key.strip_prefix(&self.root).filter(|r| !r.is_empty());
        match rel {
            Some(rel)
                if rel.len() <= MAX_RELATIVE_KEY_BYTES
                    && key.len() <= MAX_FULL_KEY_BYTES
                    && plain_segments(rel) =>
            {
                Ok(rel.to_string())
            }
            _ => Err(self.failed(
                op,
                key,
                "key is outside the pinned root or not plain segments",
            )),
        }
    }

    fn check_body(&self, op: &'static str, key: &str, body: &Bytes) -> Result<(), StoreError> {
        if body.len() > MAX_BODY_BYTES {
            return Err(self.failed(op, key, format!("body_too_large: {} bytes", body.len())));
        }
        Ok(())
    }

    /// One call, never retried. Transport failures map to the write-safe error.
    async fn send(
        &self,
        op: &'static str,
        key: &str,
        request: CountRequest,
    ) -> Result<CountReply, StoreError> {
        match self.transport.call(&request).await {
            Ok(reply) => Ok(reply),
            Err(CallError::NotSent(m)) => Err(self.failed(op, key, format!("not sent: {m}"))),
            Err(CallError::Lost(m)) => Err(self.ambiguous(op, key, format!("lost: {m}"))),
        }
    }

    /// Replies that mean "the Worker did not write", shared by the write paths.
    fn refusal(&self, op: &'static str, key: &str, reply: CountReply) -> StoreError {
        match reply {
            CountReply::Stopped => {
                self.failed(op, key, "stopped: STOP is set; nothing was written")
            }
            CountReply::StopUnknown => self.failed(
                op,
                key,
                "stop_unknown: STOP could not be read; nothing was written",
            ),
            CountReply::Rejected { reason, .. } => {
                self.failed(op, key, format!("rejected: {reason}"))
            }
            CountReply::Unknown => self.ambiguous(
                op,
                key,
                "unknown: the Worker's write may or may not have applied",
            ),
            other => self.ambiguous(op, key, format!("impossible reply to a write: {other:?}")),
        }
    }
}

impl<T: CountStoreTransport> CommitStore for CountStoreClient<T> {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        Box::pin(async move {
            let op = "put_if_absent";
            let rel = self.relative(op, key)?;
            self.check_body(op, key, &bytes)?;
            let len = bytes.len() as u64;
            match self
                .send(
                    op,
                    key,
                    CountRequest::Create {
                        key: rel,
                        body: bytes,
                    },
                )
                .await?
            {
                CountReply::Created { size, .. } if size == len => Ok(PutIfAbsent::Created),
                CountReply::Created { size, .. } => {
                    Err(self.ambiguous(op, key, format!("created {size} bytes, sent {len}")))
                }
                CountReply::Duplicate { etag } | CountReply::Conflict { etag } => match etag {
                    Some(e) if strong_etag(&e) => Ok(PutIfAbsent::AlreadyExists(ETag(e))),
                    _ => Err(self.unsupported(op, format!("no strong ETag returned for {key}"))),
                },
                other => Err(self.refusal(op, key, other)),
            }
        })
    }

    fn get<'a>(&'a self, key: &'a str, max_bytes: u64) -> StoreFuture<'a, Option<StoredObject>> {
        Box::pin(async move {
            let op = "get";
            let rel = self.relative(op, key)?;
            let too_large = |size: u64| StoreError::TooLarge {
                op,
                key: key.into(),
                limit: max_bytes.min(MAX_BODY_BYTES as u64),
                size,
            };
            match self.send(op, key, CountRequest::Get { key: rel }).await? {
                CountReply::Absent => Ok(None),
                CountReply::Object {
                    etag,
                    size,
                    body: Some(body),
                } => {
                    if body.len() as u64 != size {
                        return Err(self.failed(op, key, "reply size does not match its body"));
                    }
                    if size > max_bytes {
                        return Err(too_large(size));
                    }
                    match etag {
                        Some(e) if strong_etag(&e) => Ok(Some(StoredObject {
                            bytes: body,
                            etag: ETag(e),
                        })),
                        _ => {
                            Err(self.unsupported(op, format!("no strong ETag returned for {key}")))
                        }
                    }
                }
                CountReply::Rejected {
                    reason,
                    size: Some(size),
                } if reason == "object_too_large" => Err(too_large(size)),
                CountReply::Rejected { reason, .. } => {
                    Err(self.failed(op, key, format!("rejected: {reason}")))
                }
                other => Err(self.failed(op, key, format!("unexpected reply to get: {other:?}"))),
            }
        })
    }

    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        Box::pin(async move {
            let op = "put_if_match";
            let rel = self.relative(op, key)?;
            if self.role == CountRole::Executor {
                return Err(self.failed(
                    op,
                    key,
                    "role_denied: the executor role has no compare-and-swap",
                ));
            }
            self.check_body(op, key, &bytes)?;
            if !strong_etag(etag.as_str()) {
                return Err(self.failed(
                    op,
                    key,
                    "bad_etag: only strong 32-hex ETags can be matched",
                ));
            }
            let request = CountRequest::Cas {
                key: rel,
                body: bytes,
                etag: etag.0.clone(),
            };
            match self.send(op, key, request).await? {
                CountReply::Swapped { etag: Some(e), .. } if strong_etag(&e) => {
                    Ok(PutIfMatch::Updated(ETag(e)))
                }
                CountReply::Swapped { .. } => Err(self.ambiguous(
                    op,
                    key,
                    "swapped without a strong ETag; read the object back",
                )),
                CountReply::Stale => Ok(PutIfMatch::PreconditionFailed),
                other => Err(self.refusal(op, key, other)),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(async move {
            let op = "delete";
            let rel = self.relative(op, key)?;
            let running = rel
                .strip_prefix(RUNNING_DIR)
                .is_some_and(|id| !id.contains('/'));
            if self.role == CountRole::Executor || !running {
                return Err(self.failed(
                    op,
                    key,
                    format!(
                        "role_denied: {} may only delete the running marker, and only as coordinator",
                        self.role.name()
                    ),
                ));
            }
            match self
                .send(op, key, CountRequest::Remove { key: rel })
                .await?
            {
                CountReply::Removed => Ok(()),
                other => Err(self.refusal(op, key, other)),
            }
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        Box::pin(async move {
            let op = "list";
            let rel = prefix
                .strip_prefix(&self.root)
                .filter(|r| r.ends_with('/') && plain_segments(&r[..r.len() - 1]))
                .filter(|r| r.len() <= MAX_RELATIVE_KEY_BYTES)
                .ok_or_else(|| {
                    self.failed(
                        op,
                        prefix,
                        "prefix is outside the pinned root, not a directory, or not plain segments",
                    )
                })?
                .to_string();
            let request = CountRequest::List {
                prefix: rel.clone(),
                limit: MAX_LIST,
            };
            match self.send(op, prefix, request).await? {
                CountReply::Page {
                    truncated: true, ..
                } => Err(self.failed(
                    op,
                    prefix,
                    format!("truncated: more than {MAX_LIST} objects and the Worker has no cursor"),
                )),
                CountReply::Page { objects, .. } if objects.len() <= MAX_LIST => objects
                    .into_iter()
                    .map(|o| {
                        if !o.key.starts_with(&rel) || !plain_segments(&o.key) {
                            return Err(self.failed(
                                op,
                                prefix,
                                "listed key outside the requested prefix",
                            ));
                        }
                        Ok(ListedObject {
                            key: format!("{}{}", self.root, o.key),
                            size: o.size,
                            // Not reported by the current Worker; nothing in the protocol reads it.
                            last_modified_ms: o.uploaded_ms.unwrap_or(0),
                        })
                    })
                    .collect(),
                CountReply::Rejected { reason, .. } => {
                    Err(self.failed(op, prefix, format!("rejected: {reason}")))
                }
                other => {
                    Err(self.failed(op, prefix, format!("unexpected reply to list: {other:?}")))
                }
            }
        })
    }

    fn backend(&self) -> String {
        format!("count-store:loopback:{}", self.role.name())
    }
}

/// The STOP record's relative key, for forwarders and tests (read by both roles, written by none).
pub const STOP_RELATIVE_KEY: &str = STOP_KEY;

/// Lowercase hex of `bytes`.
pub fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(DIGITS[(b >> 4) as usize] as char);
        out.push(DIGITS[(b & 15) as usize] as char);
    }
    out
}

/// Strict lowercase-hex decoding (even length, at most [`MAX_BODY_BYTES`] bytes).
pub fn hex_decode(text: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = text.as_bytes();
    if !bytes.len().is_multiple_of(2) || bytes.len() / 2 > MAX_BODY_BYTES {
        return Err("hex body has an odd or over-long length");
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Ok(c - b'0'),
        b'a'..=b'f' => Ok(c - b'a' + 10),
        _ => Err("hex body has a non-lowercase-hex digit"),
    };
    bytes
        .chunks(2)
        .map(|p| Ok(nibble(p[0])? << 4 | nibble(p[1])?))
        .collect()
}
