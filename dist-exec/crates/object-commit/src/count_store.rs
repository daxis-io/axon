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
//! * keys must sit under the configured root and be plain `[A-Za-z0-9._=-]` segments, at most
//!   512 bytes relative and 1024 in full. Coordinator point reads, creates and removes also admit
//!   the pinned execution's `_ops/running/<execution>~<owner>` marker. The legacy marker is
//!   read-only, and the owner slot and both marker forms are coordinator-only;
//! * bodies are at most [`MAX_BODY_BYTES`]; CAS ETags must be strong (32 lowercase hex digits);
//! * the executor role has no `put_if_match` and no `delete`, and `delete` only ever names a
//!   generation-specific running marker of the pinned execution;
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

use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use futures::future::BoxFuture;
use serde::Deserialize;

use crate::ops::{RunningMarkerV1, RUNNING_DIR};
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

/// Deserializes `T` from a JSON object only. A derived struct would also accept a positional
/// array (`["stale"]`); this wrapper asks the deserializer for a map, so arrays and every other
/// shape are errors, while `T`'s own duplicate/unknown-field checks still apply to the map.
struct MapOnly<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for MapOnly<T> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for V<T> {
            type Value = MapOnly<T>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(MapOnly)
            }
        }
        d.deserialize_map(V(std::marker::PhantomData))
    }
}

/// `Some(inner)` iff the field is present on the wire, whether its value is `null` or not.
fn present<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

/// The reply as sent: presence is tracked apart from value, so an explicit `null` is never
/// mistaken for an omitted field. Duplicate and unknown fields are errors.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawReply {
    status: String,
    #[serde(default, deserialize_with = "present")]
    etag: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    size: Option<Option<u64>>,
    #[serde(default, deserialize_with = "present")]
    body: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    reason: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    truncated: Option<Option<bool>>,
    #[serde(default, deserialize_with = "present")]
    objects: Option<Option<Vec<MapOnly<WireObject>>>>,
    #[serde(default, deserialize_with = "present")]
    attempted: Option<Option<bool>>,
}

/// A validated reply: every field that is present is non-null, except `etag`, which #238 sends as
/// `null` when R2 returned none.
struct WireReply {
    status: String,
    etag: Option<String>,
    size: Option<u64>,
    body: Option<String>,
    reason: Option<String>,
    truncated: Option<bool>,
    objects: Option<Vec<MapOnly<WireObject>>>,
    attempted: Option<bool>,
}

impl RawReply {
    /// The names of the fields (besides `status`) that are present, null or not.
    fn present(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        for (name, set) in [
            ("etag", self.etag.is_some()),
            ("size", self.size.is_some()),
            ("body", self.body.is_some()),
            ("reason", self.reason.is_some()),
            ("truncated", self.truncated.is_some()),
            ("objects", self.objects.is_some()),
            ("attempted", self.attempted.is_some()),
        ] {
            if set {
                out.push(name);
            }
        }
        out
    }

    /// Rejects an explicit `null` on any field but `etag`, then drops the presence layer.
    fn into_wire(self) -> Result<WireReply, DecodeError> {
        let null = |name: &str| DecodeError(format!("`{name}` is null"));
        let strict = |name: &str, inner_is_null: bool| {
            if inner_is_null {
                Err(null(name))
            } else {
                Ok(())
            }
        };
        strict("size", matches!(self.size, Some(None)))?;
        strict("body", matches!(self.body, Some(None)))?;
        strict("reason", matches!(self.reason, Some(None)))?;
        strict("truncated", matches!(self.truncated, Some(None)))?;
        strict("objects", matches!(self.objects, Some(None)))?;
        strict("attempted", matches!(self.attempted, Some(None)))?;
        Ok(WireReply {
            status: self.status,
            etag: self.etag.flatten(),
            size: self.size.flatten(),
            body: self.body.flatten(),
            reason: self.reason.flatten(),
            truncated: self.truncated.flatten(),
            objects: self.objects.flatten(),
            attempted: self.attempted.flatten(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireObject {
    key: String,
    etag: Option<String>,
    size: u64,
    /// May be omitted (the current Worker does); an explicit `null` is an error.
    #[serde(default, deserialize_with = "present")]
    uploaded_ms: Option<Option<u64>>,
}

/// Why a wire reply could not be decoded.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("bad count-store reply: {0}")]
pub struct DecodeError(pub String);

fn clip(text: &str) -> String {
    text.chars().take(64).collect()
}

impl CountReply {
    /// Strictly decodes the forwarder's reply to `op`. Every `(op, status)` pair has an exact set
    /// of required and permitted fields (the shapes `count-store.js` emits); an extra,
    /// contradictory or missing field (`absent` with `attempted`, `rejected` with `attempted`,
    /// `unknown` without `attempted: true`, ...) is an error, as are unknown fields and statuses,
    /// replies over [`MAX_REPLY_BYTES`] and malformed bodies. A decoded reply is therefore never an
    /// authoritative absence or a definite refusal merely because one field looked right.
    pub fn from_wire(op: &str, bytes: &[u8]) -> Result<Self, DecodeError> {
        let bad = |m: &str| DecodeError(m.to_string());
        if bytes.len() > MAX_REPLY_BYTES {
            return Err(bad("reply over the bound"));
        }
        let MapOnly(raw): MapOnly<RawReply> =
            serde_json::from_slice(bytes).map_err(|e| DecodeError(e.to_string()))?;
        // Presence is judged on the wire, before nulls are folded away.
        let present = raw.present();
        let wire = raw.into_wire()?;
        let status = wire.status.as_str();
        // (required, optional) fields for this pair.
        let shape: (&[&str], &[&str]) = match (op, status) {
            ("get", "ok") => (&["size", "body"], &["etag"]),
            ("head", "ok") => (&["size"], &["etag"]),
            ("list", "ok") => (&["truncated", "objects"], &[]),
            ("get" | "head", "absent") => (&[], &[]),
            ("create", "created") | ("cas", "swapped") => (&["size"], &["etag"]),
            ("create", "duplicate" | "conflict") => (&[], &["etag"]),
            ("cas", "stale") | ("remove", "removed") => (&[], &[]),
            ("create" | "cas", "stopped" | "stop_unknown") => (&[], &[]),
            (_, "unknown") => (&["attempted"], &[]),
            ("get" | "head", "rejected") if wire.reason.as_deref() == Some("object_too_large") => {
                (&["reason", "size"], &[])
            }
            (_, "rejected") => (&["reason"], &[]),
            _ => return Err(DecodeError(format!("status `{}` for `{op}`", clip(status)))),
        };
        if let Some(missing) = shape.0.iter().find(|f| !present.contains(f)) {
            return Err(DecodeError(format!("`{status}` without `{missing}`")));
        }
        if let Some(extra) = present
            .iter()
            .find(|f| !shape.0.contains(f) && !shape.1.contains(f))
        {
            return Err(DecodeError(format!("`{status}` with unexpected `{extra}`")));
        }
        if status == "unknown" && wire.attempted != Some(true) {
            return Err(bad("`unknown` must say attempted: true"));
        }
        let etag = wire.etag.clone();
        let size = wire.size.unwrap_or(0);
        Ok(match (op, status) {
            ("get", "ok") => {
                let body = hex_decode(wire.body.as_deref().unwrap_or("")).map_err(bad)?;
                if body.len() as u64 != size {
                    return Err(bad("size does not match the body"));
                }
                CountReply::Object {
                    etag,
                    size,
                    body: Some(Bytes::from(body)),
                }
            }
            ("head", "ok") => CountReply::Object {
                etag,
                size,
                body: None,
            },
            ("list", "ok") => CountReply::Page {
                truncated: wire.truncated.unwrap_or(true),
                objects: wire
                    .objects
                    .into_iter()
                    .flatten()
                    .map(|MapOnly(o)| {
                        if matches!(o.uploaded_ms, Some(None)) {
                            return Err(bad("`uploaded_ms` is null"));
                        }
                        Ok(CountListEntry {
                            key: o.key,
                            etag: o.etag,
                            size: o.size,
                            uploaded_ms: o.uploaded_ms.flatten(),
                        })
                    })
                    .collect::<Result<_, _>>()?,
            },
            (_, "absent") => CountReply::Absent,
            (_, "created") => CountReply::Created { etag, size },
            (_, "duplicate") => CountReply::Duplicate { etag },
            (_, "conflict") => CountReply::Conflict { etag },
            (_, "swapped") => CountReply::Swapped { etag, size },
            (_, "stale") => CountReply::Stale,
            (_, "removed") => CountReply::Removed,
            (_, "stopped") => CountReply::Stopped,
            (_, "stop_unknown") => CountReply::StopUnknown,
            (_, "unknown") => CountReply::Unknown,
            _ => CountReply::Rejected {
                reason: clip(wire.reason.as_deref().unwrap_or("")),
                size: wire.size,
            },
        })
    }
}

/// A transport call that produced no usable reply.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    /// The request was certainly never delivered (for example the connection was refused).
    #[error("not sent: {0}")]
    NotSent(String),
    /// The request may have been delivered: a timeout, a reset, a non-200 or over-long reply.
    #[error("lost: {0}")]
    Lost(String),
    /// A reply arrived but is not a valid reply to this request ([`CountReply::from_wire`]
    /// failed). For a write the outcome is unknown (`Ambiguous`); for a read it fails closed.
    #[error("bad reply: {0}")]
    BadReply(String),
}

/// The scope a trusted adapter is pinned to: its role, the root inside the buckets and the one
/// execution. The client derives its point-operation scope from this binding.
///
/// Contract for implementors of [`CountStoreTransport::binding`]: the value must come from the
/// trusted adapter's own deployment-pinned configuration (for the loopback forwarder, its answer
/// to the one startup `binding` handshake, [`BINDING_REQUEST`]), be taken once when the transport
/// is established, and never be derived from caller or test-supplied settings. This type cannot
/// prove that by itself; this crate does not wire a production adapter, so the proof belongs to
/// the eventual dedicated forwarder and is kept out of the client on purpose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeBinding {
    role: CountRole,
    root: String,
    execution_id: String,
}

/// The startup handshake request the forwarder answers with its pinned [`ScopeBinding`]. It
/// performs no store operation and carries no argument.
pub const BINDING_REQUEST: &[u8] = br#"{"op":"binding"}"#;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireBinding {
    status: String,
    role: String,
    root: String,
    execution_id: String,
}

impl ScopeBinding {
    /// `root` is decoded plain segments with a trailing `/`; the execution follows the front
    /// door's 1–64 byte identity grammar and cannot start with an underscore.
    pub fn new(role: CountRole, root: &str, execution_id: &str) -> Result<Self, ConfigError> {
        let trimmed = root.strip_suffix('/').unwrap_or("");
        if !root.ends_with('/')
            || !plain_segments(trimmed)
            || root.len() >= MAX_RELATIVE_KEY_BYTES
            || execution_id.len() > 64
            || execution_id.starts_with('_')
            || !marker_identity(execution_id)
        {
            return Err(ConfigError(
                "expected a plain decoded root ending in `/` and a valid front door execution ID"
                    .into(),
            ));
        }
        Ok(Self {
            role,
            root: root.into(),
            execution_id: execution_id.into(),
        })
    }

    /// Strictly decodes the forwarder's answer to [`BINDING_REQUEST`].
    pub fn from_wire(bytes: &[u8]) -> Result<Self, ConfigError> {
        let bad = |m: String| ConfigError(m);
        if bytes.len() > 4096 {
            return Err(bad("binding reply over the bound".into()));
        }
        let MapOnly(wire): MapOnly<WireBinding> =
            serde_json::from_slice(bytes).map_err(|e| bad(format!("binding reply: {e}")))?;
        let role = match wire.role.as_str() {
            "coordinator" => CountRole::Coordinator,
            "executor" => CountRole::Executor,
            _ => return Err(bad("binding reply names an unknown role".into())),
        };
        if wire.status != "bound" {
            return Err(bad("binding reply is not `bound`".into()));
        }
        Self::new(role, &wire.root, &wire.execution_id)
    }

    pub fn role(&self) -> CountRole {
        self.role
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }
}

/// Carries one typed request to the fixed loopback forwarder and returns its decoded reply.
///
/// Implementations must: never follow redirects, never read proxy environment, never retry, bound
/// every call with a deadline (a missed deadline is [`CallError::Lost`]), and stop reading a
/// reply at [`MAX_REPLY_BYTES`]. They must not choose a role, a bucket or a root, and must report
/// the scope they are pinned to through [`CountStoreTransport::binding`] (see [`ScopeBinding`]).
pub trait CountStoreTransport: crate::store::MaybeSendSync {
    /// The adapter's verified, immutable scope for the life of this transport.
    fn binding(&self) -> &ScopeBinding;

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
    execution_id: String,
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

fn marker_identity(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn strong_etag(etag: &str) -> bool {
    etag.len() == 32 && etag.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

impl<T: CountStoreTransport> CountStoreClient<T> {
    /// A client for exactly the scope the transport is bound to; there is no way to give a
    /// different root, role or execution.
    pub fn new(transport: T) -> Self {
        let role = transport.binding().role();
        let root = transport.binding().root().to_string();
        let execution_id = transport.binding().execution_id().to_string();
        Self {
            transport,
            role,
            root,
            execution_id,
        }
    }

    /// Like [`Self::new`], but refuses a transport whose bound scope is not `expected` (checked
    /// before any operation).
    pub fn new_expecting(transport: T, expected: &ScopeBinding) -> Result<Self, ConfigError> {
        if transport.binding() != expected {
            return Err(ConfigError(
                "the transport is bound to a different role, root or execution".into(),
            ));
        }
        Ok(Self::new(transport))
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

    fn point_key_allowed(&self, op: &str, rel: &str) -> bool {
        if let Some(marker) = rel.strip_prefix(RUNNING_DIR) {
            if self.role != CountRole::Coordinator {
                return false;
            }
            if let Some((execution, owner)) = marker.split_once('~') {
                // The producer's token alphabet, with the Worker adapter's length bound.
                return execution == self.execution_id
                    && matches!(op, "get" | "put_if_absent" | "delete")
                    && owner.len() <= 128
                    && marker_identity(owner);
            }
            return marker == self.execution_id && op == "get";
        }
        if let Some(execution) = rel.strip_prefix("_ops/owners/") {
            return self.role == CountRole::Coordinator
                && execution == self.execution_id
                && matches!(op, "get" | "put_if_absent" | "put_if_match");
        }
        plain_segments(rel)
    }

    /// The Worker-relative form of a full object key, or why it is refused (no call is made).
    fn relative(&self, op: &'static str, key: &str) -> Result<String, StoreError> {
        let rel = key.strip_prefix(&self.root).filter(|r| !r.is_empty());
        match rel {
            Some(rel)
                if rel.len() <= MAX_RELATIVE_KEY_BYTES
                    && key.len() <= MAX_FULL_KEY_BYTES
                    && self.point_key_allowed(op, rel) =>
            {
                Ok(rel.to_string())
            }
            _ => Err(self.failed(
                op,
                key,
                "key is outside the pinned scope or invalid for this point operation",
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
        let reply = self.transport.call(&request).await;
        match reply {
            Ok(reply) => Ok(reply),
            Err(CallError::NotSent(m)) => Err(self.failed(op, key, format!("not sent: {m}"))),
            Err(CallError::Lost(m)) => Err(self.ambiguous(op, key, format!("lost: {m}"))),
            Err(CallError::BadReply(m)) if request.is_write() => Err(self.ambiguous(
                op,
                key,
                format!("unusable reply to a write, outcome unknown: {m}"),
            )),
            Err(CallError::BadReply(m)) => {
                Err(self.failed(op, key, format!("unusable reply: {m}")))
            }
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
            if let Some((execution, owner)) = rel
                .strip_prefix(RUNNING_DIR)
                .and_then(|marker| marker.split_once('~'))
            {
                let marker: RunningMarkerV1 = serde_json::from_slice(&bytes)
                    .map_err(|_| self.failed(op, key, "invalid running marker payload"))?;
                // The binding supplies the decoded prefix but no bucket or URI scheme.
                let expected = format!("{}x/{execution}/", self.root);
                if marker.version != 1
                    || marker.execution_id != execution
                    || marker.owner != owner
                    || !OutputRootV3::parse(&marker.execution_root)
                        .is_ok_and(|root| root.object_prefix() == expected)
                {
                    return Err(self.failed(
                        op,
                        key,
                        "running marker payload is outside the pinned scope or generation",
                    ));
                }
            }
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
                    if body.len() as u64 != size || size > MAX_BODY_BYTES as u64 {
                        return Err(self.failed(
                            op,
                            key,
                            "reply size does not match its body or exceeds the Worker bound",
                        ));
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
                } if reason == "object_too_large" && size > MAX_BODY_BYTES as u64 => {
                    Err(too_large(size))
                }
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
            let len = bytes.len() as u64;
            let request = CountRequest::Cas {
                key: rel,
                body: bytes,
                etag: etag.0.clone(),
            };
            match self.send(op, key, request).await? {
                CountReply::Swapped {
                    etag: Some(e),
                    size,
                } if strong_etag(&e) && size == len => Ok(PutIfMatch::Updated(ETag(e))),
                CountReply::Swapped { .. } => Err(self.ambiguous(
                    op,
                    key,
                    "swapped without a strong ETag or with another size; read the object back",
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
                // The Worker classifies `prefix + "x"`: that key obeys both key bounds.
                .filter(|r| {
                    r.len() < MAX_RELATIVE_KEY_BYTES
                        && self.root.len() + r.len() < MAX_FULL_KEY_BYTES
                })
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
                CountReply::Page { objects, .. } if objects.len() <= MAX_LIST => {
                    let mut seen = std::collections::BTreeSet::new();
                    objects
                        .into_iter()
                        .map(|o| {
                            let valid = o.key.len() > rel.len()
                                && o.key.starts_with(&rel)
                                && o.key.len() <= MAX_RELATIVE_KEY_BYTES
                                && self.root.len() + o.key.len() <= MAX_FULL_KEY_BYTES
                                && plain_segments(&o.key)
                                && o.etag.as_deref().is_none_or(strong_etag)
                                && seen.insert(o.key.clone());
                            if !valid {
                                return Err(self.failed(
                                op,
                                prefix,
                                "listed key is invalid, duplicated or outside the requested prefix",
                            ));
                            }
                            Ok(ListedObject {
                                key: format!("{}{}", self.root, o.key),
                                size: o.size,
                                // Not reported by the current Worker; nothing in the protocol reads it.
                                last_modified_ms: o.uploaded_ms.unwrap_or(0),
                            })
                        })
                        .collect()
                }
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
