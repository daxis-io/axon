use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use axon_scan_task::location::TableRoot;
use axon_scan_task::stream::{Identity, Metrics};
use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header::{CONNECTION, CONTENT_ENCODING, HOST, HeaderValue, RANGE};
use hyper::{HeaderMap, Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout_at};

use super::store::Cache;
use crate::process::request_cancel;

pub(super) const ADDRESS: &str = "http://gate.internal";
pub(super) type Result<T> = std::result::Result<T, &'static str>;
pub(crate) const MAX_SLICES: usize = 192;
pub(crate) const SLICE_BYTES: u64 = 32 << 20;
pub(crate) const ROW_GROUPS: usize = 32;
pub(crate) const ROW_GROUP_BYTES: u64 = 16 << 20;
// Eight 1,024-byte object prefixes can more than double in size when URL-encoded.
const BIND_BYTES: usize = 64 << 10;
const RETRY_DELAY: Duration = Duration::from_millis(200);
pub(super) const AMBIGUOUS: &str = "guest_gate_unavailable";

#[derive(Clone, Copy)]
pub(super) enum Door {
    Private,
    #[cfg(test)]
    Loopback(std::net::SocketAddr),
    #[cfg(test)]
    Pending,
}

impl Door {
    pub(crate) async fn connect(self) -> std::io::Result<TcpStream> {
        match self {
            Self::Private => TcpStream::connect(("gate.internal", 80)).await,
            #[cfg(test)]
            Self::Pending => std::future::pending().await,
            #[cfg(test)]
            Self::Loopback(address) => {
                assert!(address.ip().is_loopback());
                TcpStream::connect(address).await
            }
        }
    }
}

pub(super) struct Credentials {
    pub(super) door: Door,
    headers: HeaderMap,
}

impl Credentials {
    pub(super) fn new(door: Door, job: &str, attempt: &str, boot: &str) -> Result<Self> {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("x-axon-job", job),
            ("x-axon-attempt", attempt),
            ("x-axon-boot", boot),
        ] {
            if value.is_empty() || value.len() > 256 || value.contains(',') {
                return Err("guest_input_invalid");
            }
            let mut header = HeaderValue::from_str(value).map_err(|_| "guest_input_invalid")?;
            header.set_sensitive(true);
            headers.insert(name, header);
        }
        Ok(Self { door, headers })
    }

    pub(crate) fn authenticate(&self, headers: &mut HeaderMap) {
        headers.extend(self.headers.clone());
        headers.insert(HOST, HeaderValue::from_static("gate.internal"));
    }

    async fn request(
        &self,
        method: Method,
        uri: &str,
        range: Option<HeaderValue>,
        cap: usize,
        deadline: Instant,
    ) -> Result<Reply> {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(range) = range {
            builder = builder.header(RANGE, range);
        }
        self.exchange(builder, Bytes::new(), cap, false, deadline)
            .await
    }

    pub(super) async fn exchange(
        &self,
        builder: hyper::http::request::Builder,
        body: Bytes,
        cap: usize,
        read_busy: bool,
        deadline: Instant,
    ) -> Result<Reply> {
        self.exchange_tracked(builder, body, cap, read_busy, deadline, &mut false)
            .await
    }

    pub(super) async fn exchange_tracked(
        &self,
        builder: hyper::http::request::Builder,
        body: Bytes,
        cap: usize,
        read_busy: bool,
        deadline: Instant,
        send_started: &mut bool,
    ) -> Result<Reply> {
        if Instant::now() >= deadline {
            return Err(AMBIGUOUS);
        }
        timeout_at(deadline, async {
            let tcp = self.door.connect().await.map_err(|_| AMBIGUOUS)?;
            let (mut sender, connection) = http1::Builder::new()
                .max_buf_size(64 << 10)
                .handshake(TokioIo::new(tcp))
                .await
                .map_err(|_| AMBIGUOUS)?;
            let driver = tokio::spawn(async move {
                let _ = connection.await;
            });
            let _driver = Driver(driver);
            let mut request = builder
                .header(CONNECTION, "close")
                .body(Full::new(body))
                .map_err(|_| "guest_gate_protocol")?;
            self.authenticate(request.headers_mut());
            if Instant::now() >= deadline {
                return Err(AMBIGUOUS);
            }
            *send_started = true;
            let response = sender.send_request(request).await.map_err(|_| AMBIGUOUS)?;
            let (parts, mut stream) = response.into_parts();
            if parts.headers.contains_key(CONTENT_ENCODING) {
                return Err("guest_gate_protocol");
            }
            let mut body = BytesMut::new();
            if parts.status.is_success()
                || (read_busy && parts.status == StatusCode::SERVICE_UNAVAILABLE)
            {
                while let Some(frame) = stream.frame().await {
                    let frame = frame.map_err(|_| AMBIGUOUS)?;
                    if let Ok(bytes) = frame.into_data() {
                        if bytes.len() > cap - body.len() {
                            return Err("guest_metadata_limit");
                        }
                        body.extend_from_slice(&bytes);
                    }
                }
            }
            Ok(Reply {
                status: parts.status,
                headers: parts.headers,
                body: Bytes::copy_from_slice(&body),
            })
        })
        .await
        .map_err(|_| AMBIGUOUS)?
    }

    pub(super) async fn bind(self, startup: Instant) -> Result<(Gate, BTreeMap<String, String>)> {
        for index in 0..3 {
            if index > 0 && timeout_at(startup, sleep(RETRY_DELAY)).await.is_err() {
                break;
            }
            let t0 = Instant::now();
            if t0 >= startup {
                break;
            }
            let attempt = startup.min(t0 + Duration::from_millis(1400));
            let response = match self
                .request(Method::POST, "/v1/bind", None, BIND_BYTES, attempt)
                .await
            {
                Err(AMBIGUOUS) => continue,
                other => other?,
            };
            if response.status == StatusCode::BAD_GATEWAY {
                continue;
            }
            if response.status != StatusCode::OK {
                return Err("guest_bind_refused");
            }
            let result: Bound =
                serde_json::from_slice(&response.body).map_err(|_| "guest_bind_protocol")?;
            let deadline = result.query_deadline(t0)?;
            if deadline <= Instant::now() || Instant::now() >= startup {
                return Err("guest_bind_deadline");
            }
            result.validate_roots()?;
            return Ok((Gate::new(self, deadline, result.limits), result.roots));
        }
        Err("guest_bind_unavailable")
    }
}

struct Driver(tokio::task::JoinHandle<()>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Clone)]
pub(super) struct Reply {
    pub(super) status: StatusCode,
    pub(super) headers: HeaderMap,
    pub(super) body: Bytes,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Limits {
    metadata: usize,
    scan: usize,
    upload: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bound {
    ok: bool,
    now: u64,
    deadline: u64,
    limits: Limits,
    roots: BTreeMap<String, String>,
}

impl Bound {
    fn query_deadline(&self, sent: Instant) -> Result<Instant> {
        let ms = self
            .deadline
            .checked_sub(self.now)
            .filter(|ms| (1..=900_000).contains(ms))
            .ok_or("guest_bind_deadline")?;
        if !self.ok
            || self.limits.metadata > 512
            || self.limits.scan > 256
            || self.limits.upload > 160
        {
            return Err("guest_bind_protocol");
        }
        Ok(sent + Duration::from_millis(ms))
    }

    fn validate_roots(&self) -> Result<()> {
        if !(1..=8).contains(&self.roots.len()) {
            return Err("guest_bind_protocol");
        }
        let mut roots = Vec::new();
        for root in self.roots.values() {
            if !(root.starts_with("s3://") || root.starts_with("r2://")) {
                return Err("guest_bind_protocol");
            }
            let root = TableRoot::parse(root).map_err(|_| "guest_bind_protocol")?;
            if root.object_prefix().is_empty()
                || roots.iter().any(|other| root.physically_overlaps(other))
            {
                return Err("guest_bind_protocol");
            }
            roots.push(root);
        }
        Ok(())
    }
}

struct Units {
    metadata: usize,
    retries: usize,
    primary: usize,
    reserved: Option<usize>,
    slices: HashMap<(u64, u32), u8>,
}

#[derive(Default)]
pub(super) struct ScanReport {
    pub(super) slices: usize,
    pub(super) sends: usize,
    pub(super) bytes: u64,
    pub(super) millis: u64,
}

pub(crate) struct Gate {
    pub(super) credentials: Credentials,
    pub(crate) deadline: Instant,
    pub(crate) upload_limit: usize,
    pub(crate) stopped: watch::Sender<Option<&'static str>>,
    units: Mutex<Units>,
    scanned: Mutex<(u64, u64)>,
    pub(super) cache: tokio::sync::Mutex<Cache>,
}

impl Gate {
    fn new(credentials: Credentials, deadline: Instant, limits: Limits) -> Self {
        let retries = limits.scan.div_ceil(4);
        Self {
            credentials,
            deadline,
            upload_limit: limits.upload,
            stopped: watch::channel(None).0,
            cache: tokio::sync::Mutex::new(Cache::default()),
            scanned: Mutex::new((0, 0)),
            units: Mutex::new(Units {
                metadata: limits.metadata,
                retries,
                primary: limits.scan - retries,
                reserved: None,
                slices: HashMap::new(),
            }),
        }
    }

    pub(crate) fn record_scan(&self, metrics: Metrics) {
        let mut scanned = self.scanned.lock().unwrap();
        scanned.0 = scanned.0.saturating_add(metrics.bytes_fetched);
        scanned.1 = scanned.1.saturating_add(metrics.scan_ms);
    }

    pub(super) fn scan_report(&self) -> ScanReport {
        let units = self.units.lock().unwrap();
        let (bytes, millis) = *self.scanned.lock().unwrap();
        ScanReport {
            slices: units.reserved.unwrap_or_default(),
            sends: units.slices.values().map(|sends| usize::from(*sends)).sum(),
            bytes,
            millis,
        }
    }

    pub(crate) fn reject(&self, code: &'static str) -> &'static str {
        request_cancel(&self.stopped, code);
        code
    }

    pub(crate) fn reserve(&self, count: usize) -> Result<()> {
        let mut units = self.units.lock().unwrap();
        if count > MAX_SLICES {
            return Err(self.reject("guest_scan_slice_count"));
        }
        if count > units.primary || units.reserved.is_some() {
            return Err(self.reject("guest_scan_primary_units"));
        }
        units.reserved = Some(count);
        Ok(())
    }

    pub(crate) fn charge_scan(&self, identity: &Identity) -> Result<()> {
        if let Some(code) = *self.stopped.borrow() {
            return Err(code);
        }
        let mut units = self.units.lock().unwrap();
        let key = (identity.scan, identity.slice);
        if let Some(&sends) = units.slices.get(&key) {
            if sends == 4 || units.retries == 0 {
                return Err(self.reject("guest_scan_retries_exhausted"));
            }
            units.retries -= 1;
            units.slices.insert(key, sends + 1);
        } else {
            if units
                .reserved
                .is_none_or(|count| units.slices.len() >= count)
            {
                return Err(self.reject("guest_scan_primary_units"));
            }
            units.slices.insert(key, 1);
        }
        Ok(())
    }

    pub(crate) fn scan_sends(&self, identity: &Identity) -> u8 {
        self.units.lock().unwrap().slices[&(identity.scan, identity.slice)]
    }

    pub(crate) async fn connect(&self) -> std::io::Result<TcpStream> {
        self.credentials.door.connect().await
    }

    pub(crate) fn authenticate(&self, headers: &mut HeaderMap) {
        self.credentials.authenticate(headers);
    }

    pub(super) async fn metadata(
        &self,
        uri: &str,
        range: Option<HeaderValue>,
        log: bool,
        cap: usize,
    ) -> Result<Reply> {
        let mut stopped = self.stopped.subscribe();
        for index in 0..3 {
            if index > 0 {
                tokio::select! {
                    biased;
                    reason = stopped.wait_for(Option::is_some) => {
                        return Err(reason.ok().and_then(|value| *value).unwrap_or(AMBIGUOUS));
                    }
                    delayed = timeout_at(self.deadline, sleep(RETRY_DELAY)) => {
                        if delayed.is_err() {
                            break;
                        }
                    }
                }
            }
            if let Some(code) = *self.stopped.borrow() {
                return Err(code);
            }
            {
                let mut units = self.units.lock().unwrap();
                units.metadata = units.metadata.checked_sub(1).ok_or_else(|| {
                    self.reject(if log {
                        "guest_log_units"
                    } else {
                        "guest_footer_units"
                    })
                })?;
            }
            let cutoff = self.deadline.min(Instant::now() + Duration::from_secs(10));
            match self
                .credentials
                .request(Method::GET, uri, range.clone(), cap, cutoff)
                .await
            {
                Ok(reply) if reply.status == StatusCode::CONFLICT => {
                    return Err(self.reject("guest_gate_conflict"));
                }
                Ok(reply) if reply.status != StatusCode::BAD_GATEWAY => return Ok(reply),
                Err(code) if code != AMBIGUOUS => return Err(self.reject(code)),
                _ if index < 2 && Instant::now() < self.deadline => {}
                _ => break,
            }
        }
        Err(self.reject(AMBIGUOUS))
    }
}

#[cfg(test)]
mod tests;
