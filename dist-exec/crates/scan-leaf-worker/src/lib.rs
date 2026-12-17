#![cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod pure;
#[cfg(target_arch = "wasm32")]
mod r2_store;
mod supplied;

#[cfg(target_arch = "wasm32")]
mod worker_impl {
    use super::pure::{
        body_chunk_ok, body_length_ok, clamp, lease_remaining, metrics_json, read_header,
        secret_eq, stop_source, Budget, Config, Gate, Prefix, Rejection, StopSource, SECRET_HEADER,
    };
    use super::r2_store::R2CommitStore;
    use super::supplied;
    #[cfg(not(feature = "local-stop"))]
    use axon_object_commit::StoreError;
    use axon_object_commit::{synthetic, CountingStore, OpCounts, StoreFuture};
    use axon_scan_leaf::{
        Bytes, Clock, ExportOptions, IoError, PreparedSuppliedTaskV1, RangeFuture, RangeReader,
        SuppliedError, TaskRejected, TaskRejectedV3,
    };
    use axon_scan_task::v3::{OutputKindV3, OutputRootV3, TaskEnvelopeV3, TaskKindV3};
    use axon_scan_task::{DecodeError, ScanTask};
    use futures::StreamExt;
    use std::cell::Cell;
    use std::sync::Arc;
    use std::{ops::Range, rc::Rc};
    use worker::*;

    const MAX_BODY: usize = 1024 * 1024;
    /// Contract version 3 tasks (never served on `/scan`).
    const V3_TASKS: &str = "/v3/tasks";
    /// Out-of-band export metrics (JSON), including WASM linear memory.
    const EXPORT_METRICS_HEADER: &str = "x-axon-export-metrics";
    /// `GET /v1/metrics`: this isolate's counters (authenticated). Each isolate counts only
    /// what it served; hosted totals come from R2's own analytics.
    const METRICS: &str = "/v1/metrics";
    /// `POST` of one private supplied-bytes envelope (`RECIPIENT_MODE = "private_supplied"` only).
    const PRIVATE_SCAN: &str = "/private/v1/supplied-scan";
    /// `GET` of the private route's counters (adapter secret required).
    const PRIVATE_METRICS: &str = "/private/v1/metrics";
    /// The longest the private route waits for one request body, before the adapter may retry.
    const UPLOAD_DEADLINE_MS: u64 = 10_000;

    /// This isolate's counters since it started.
    #[derive(Default)]
    struct Counters {
        admitted: Cell<u64>,
        refused_busy: Cell<u64>,
        refused_stopped: Cell<u64>,
        refused_unauthorized: Cell<u64>,
        /// Private route refusals before admission (envelope, snapshot, binding, limit).
        refused_pre_admission: Cell<u64>,
        /// `TABLES` ranged GETs.
        table: Arc<OpCounts>,
        /// `OUTPUT` operations (parts, pages, receipts, STOP record reads).
        output: Arc<OpCounts>,
    }
    fn bump(cell: &Cell<u64>) {
        cell.set(cell.get().saturating_add(1));
    }

    /// The WASM linear memory size in bytes: it only grows, so it is the isolate's high-water
    /// mark.
    fn wasm_memory_bytes() -> u64 {
        (core::arch::wasm32::memory_size(0) as u64) * 65_536
    }
    thread_local! { static GATE: Rc<Gate> = Rc::new(Gate::default()); }
    thread_local! { static COUNTERS: Rc<Counters> = Rc::new(Counters::default()); }
    struct R2Reader {
        bucket: Bucket,
        verified: synthetic::VerifiedObjects,
        prefix: Prefix,
        counts: Arc<OpCounts>,
    }
    impl R2Reader {
        async fn bounded_object(
            &self,
            key: String,
            limit: usize,
        ) -> std::result::Result<Vec<u8>, String> {
            self.counts.note_get(0);
            let object = self
                .bucket
                .get(&key)
                .execute()
                .await
                .map_err(|e| e.to_string())?
                .ok_or("missing synthetic object")?;
            if object.size() > limit as u64 {
                return Err("synthetic object too large".into());
            }
            let mut stream = object
                .body()
                .ok_or("missing synthetic body")?
                .stream()
                .map_err(|e| e.to_string())?;
            let mut bytes = Vec::with_capacity(limit);
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|e| e.to_string())?;
                self.counts.note_read_bytes(chunk.len() as u64);
                if chunk.len() > limit - bytes.len() {
                    return Err("synthetic object too large".into());
                }
                bytes.extend_from_slice(&chunk);
            }
            Ok(bytes)
        }
    }

    impl RangeReader for R2Reader {
        fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
            Box::pin(async move {
                let key = self.prefix.key(location).map_err(|e| {
                    IoError::new(format!("location refused by TABLE_URI_PREFIX: {e}"))
                })?;
                if key.starts_with(synthetic::NAMESPACE) {
                    return self
                        .verified
                        .range(&key, range, |key, limit| self.bounded_object(key, limit))
                        .await
                        .map_err(IoError::new);
                }
                let length = range
                    .end
                    .checked_sub(range.start)
                    .filter(|n| *n > 0)
                    .ok_or_else(|| IoError::new("invalid range"))?;
                let bytes = self
                    .counts
                    .count_range_get(async {
                        let object = self
                            .bucket
                            .get(&key)
                            .range(worker::Range::OffsetWithLength {
                                offset: range.start,
                                length,
                            })
                            .execute()
                            .await
                            .map_err(|e| IoError::new(e.to_string()))?
                            .ok_or_else(|| IoError::new("object missing"))?;
                        object
                            .body()
                            .ok_or_else(|| IoError::new("object body missing"))?
                            .bytes()
                            .await
                            .map_err(|e| IoError::new(e.to_string()))
                    })
                    .await?;
                if bytes.len() as u64 != length {
                    return Err(IoError::new("short R2 range"));
                }
                Ok(Bytes::from(bytes))
            })
        }
    }
    struct WallClock;
    impl Clock for WallClock {
        fn now_ms(&self) -> u64 {
            js_sys::Date::now() as u64
        }
    }
    /// The response for a refused request: exactly `Rejection`'s status, body and headers.
    fn reject(rejection: Rejection) -> Result<Response> {
        let mut response =
            Response::from_bytes(rejection.body().into_bytes())?.with_status(rejection.status);
        let headers = response.headers_mut();
        headers.set("Content-Type", "application/json")?;
        for (name, value) in rejection.headers() {
            headers.set(name, value)?;
        }
        Ok(response)
    }
    fn error(status: u16, code: &'static str) -> Result<Response> {
        reject(Rejection::new(status, code))
    }
    fn method_not_allowed(allow: &str) -> Result<Response> {
        let mut response = error(405, "method_not_allowed")?;
        response.headers_mut().set("Allow", allow)?;
        Ok(response)
    }
    #[event(fetch)]
    async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
        // `RECIPIENT_MODE` absent or "public" is the existing ingress, unchanged. The private
        // recipient is a separate configuration with no TABLES, OUTPUT or STOP binding.
        match env
            .var("RECIPIENT_MODE")
            .ok()
            .map(|v| v.to_string())
            .as_deref()
        {
            None | Some("public") => {}
            Some("private_supplied") => return private_fetch(req, &env).await,
            Some(_) => return error(503, "invalid_config"),
        }
        let path = req.path();
        let v3 = path == V3_TASKS;
        if path != "/healthz" && path != "/scan" && path != METRICS && !v3 {
            return error(404, "not_found");
        }
        if path == "/healthz" {
            return if req.method() == Method::Get {
                Response::ok("ok")
            } else {
                method_not_allowed("GET")
            };
        }
        let metrics = path == METRICS;
        if metrics && req.method() != Method::Get {
            return method_not_allowed("GET");
        }
        if !metrics && req.method() != Method::Post {
            return method_not_allowed("POST");
        }
        let counters = COUNTERS.with(Rc::clone);
        let secret = match env.secret("LEAF_SHARED_SECRET") {
            Ok(s) if !s.to_string().is_empty() => s.to_string(),
            _ => return error(503, "secret_not_configured"),
        };
        let supplied = match read_header(SECRET_HEADER, req.headers().get(SECRET_HEADER)) {
            Ok(value) => value.unwrap_or_default(),
            Err(rejection) => return reject(rejection),
        };
        if !secret_eq(secret.as_bytes(), supplied.as_bytes()) {
            bump(&counters.refused_unauthorized);
            return error(401, "unauthorized");
        }
        if metrics {
            let (table, output) = (counters.table.snapshot(), counters.output.snapshot());
            let mut response = Response::from_bytes(
                metrics_json(&[
                    ("admitted", counters.admitted.get()),
                    ("refused_busy", counters.refused_busy.get()),
                    ("refused_stopped", counters.refused_stopped.get()),
                    ("refused_unauthorized", counters.refused_unauthorized.get()),
                    ("table_get", table.get),
                    ("table_bytes_read", table.bytes_read),
                    ("output_get", output.get),
                    ("output_put", output.put),
                    ("output_list", output.list),
                    ("output_delete", output.delete),
                    ("output_bytes_read", output.bytes_read),
                    ("output_bytes_written", output.bytes_written),
                    ("output_put_rejected", output.put_rejected),
                    ("output_put_ambiguous", output.put_ambiguous),
                    ("output_bytes_ambiguous", output.bytes_ambiguous),
                    ("wasm_memory_bytes", wasm_memory_bytes()),
                ])
                .into_bytes(),
            )?;
            response
                .headers_mut()
                .set("Content-Type", "application/json")?;
            return Ok(response);
        }
        let prefix = env.var("TABLE_URI_PREFIX").ok().map(|v| v.to_string());
        let concurrency = env.var("MAX_CONCURRENT_SCANS").ok().map(|v| v.to_string());
        let ceiling = env.var("MAX_BUFFERED_BYTES").ok().map(|v| v.to_string());
        let lease = env.var("MAX_SCAN_LEASE_MS").ok().map(|v| v.to_string());
        let config = match Config::parse(
            prefix.as_deref(),
            concurrency.as_deref(),
            ceiling.as_deref(),
            lease.as_deref(),
        ) {
            Some(c) => c,
            None => return error(503, "invalid_config"),
        };
        // Admission and writes share one STOP authority under the configured output root.
        let output_prefix = env.var("OUTPUT_URI_PREFIX").ok().map(|v| v.to_string());
        let scan_only = cfg!(feature = "local-stop")
            .then(|| env.var("SCAN_ONLY").ok().map(|v| v.to_string()))
            .flatten();
        let stop = match stop_source(
            output_prefix.as_deref(),
            scan_only.as_deref(),
            &config.prefix,
            env.bucket("OUTPUT").is_ok(),
        ) {
            StopSource::ScanOnly => None,
            StopSource::OutputUnbound => return error(503, "output_not_configured"),
            StopSource::Record(root) => match StopAuthority::bind(&env, root, &counters) {
                Some(stop) => Some(stop),
                None => return stop_unknown(&counters),
            },
            StopSource::Unusable(_) => return stop_unknown(&counters),
        };
        if let Some(stop) = &stop {
            if let Some(refused) = stop_refusal(stop, &counters).await {
                return refused;
            }
        }
        let gate = GATE.with(Rc::clone);
        let expires_at = WallClock.now_ms().saturating_add(config.lease_ms);
        let _permit = match gate.acquire(config.concurrency, WallClock.now_ms(), config.lease_ms) {
            Some(p) => p,
            None => {
                bump(&counters.refused_busy);
                return error(503, "busy");
            }
        };
        bump(&counters.admitted);
        // Admitted: a STOP set while this request waited still refuses it.
        if let Some(stop) = &stop {
            if let Some(refused) = stop_refusal(stop, &counters).await {
                return refused;
            }
        }
        let length = match read_header("content-length", req.headers().get("content-length")) {
            Ok(v) => v,
            Err(rejection) => return reject(rejection),
        };
        if !body_length_ok(length.as_deref(), MAX_BODY) {
            return error(413, "body_too_large");
        }
        let mut stream = match req.stream() {
            Ok(stream) => stream,
            Err(_) => return error(400, "invalid_task_json"),
        };
        let mut body = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(_) => return error(400, "invalid_task_json"),
            };
            if !body_chunk_ok(body.len(), chunk.len(), MAX_BODY) {
                return error(413, "body_too_large");
            }
            body.extend_from_slice(&chunk);
        }
        let json = match std::str::from_utf8(&body) {
            Ok(json) => json,
            Err(_) => return error(400, "invalid_task_json"),
        };
        if v3 {
            return v3_task(json, &env, config, expires_at, &counters, stop.as_ref()).await;
        }
        // Contract versions 1 and 2; the result answers in the task's version.
        let mut task = match ScanTask::from_json(json) {
            Ok(task) => task,
            Err(DecodeError::UnsupportedVersion(_)) => {
                return error(400, "unsupported_contract_version")
            }
            Err(_) => return error(400, "invalid_task_json"),
        };
        let remaining = match lease_remaining(expires_at, WallClock.now_ms()) {
            Ok(remaining) => remaining,
            Err(rejection) => return reject(rejection),
        };
        task.set_deadline_ms(clamp(task.deadline_ms(), remaining));
        task.set_max_buffered_bytes(clamp(
            task.max_buffered_bytes(),
            config.ceiling / config.concurrency as u64,
        ));
        let bucket = match env.bucket("TABLES") {
            Ok(b) => b,
            Err(_) => return error(503, "invalid_config"),
        };
        let reader = R2Reader {
            bucket,
            verified: Default::default(),
            prefix: config.prefix,
            counts: counters.table.clone(),
        };
        match axon_scan_leaf::execute(&task, &reader, &WallClock).await {
            Ok(result) => Response::from_json(&result),
            Err(TaskRejected::UnsupportedVersion(_)) => error(400, "unsupported_contract_version"),
            Err(TaskRejected::EmptyQueryId | TaskRejected::EmptyTaskId) => {
                error(400, "invalid_task_identity")
            }
        }
    }

    /// The private recipient: `GET /healthz`, `POST /private/v1/supplied-scan` and
    /// `GET /private/v1/metrics`. Every other path is 404, including `/scan` and `/v3/tasks`.
    ///
    /// Order, and what each step guarantees:
    /// 1. The adapter secret. An unauthenticated request never takes the permit or reads a byte.
    /// 2. The per-instance permit, acquired before the body is read and held until this function
    ///    returns. With the default `MAX_CONCURRENT_SCANS = 1`, one upload, verification or scan
    ///    runs at a time.
    /// 3. The declared length, then the body, read within `UPLOAD_DEADLINE_MS` (never past the
    ///    lease) and within the source budget.
    /// 4. The parse (declared sizes checked before any base64 is decoded), then the leaf's one
    ///    shared validation, `PreparedSuppliedTaskV1::prepare`.
    /// 5. The lease is checked again. Only then is `admitted` incremented, and the bound task runs
    ///    under the remaining lease.
    async fn private_fetch(mut req: Request, env: &Env) -> Result<Response> {
        let path = req.path();
        let method = req.method();
        if path == "/healthz" {
            return if method == Method::Get {
                Response::ok("ok")
            } else {
                method_not_allowed("GET")
            };
        }
        if path != PRIVATE_SCAN && path != PRIVATE_METRICS {
            return error(404, "not_found");
        }
        let metrics = path == PRIVATE_METRICS;
        let allow = if metrics { "GET" } else { "POST" };
        if (metrics && method != Method::Get) || (!metrics && method != Method::Post) {
            return method_not_allowed(allow);
        }
        let counters = COUNTERS.with(Rc::clone);
        let secret = match env.secret("PRIVATE_ADAPTER_SECRET") {
            Ok(s) if !s.to_string().is_empty() => s.to_string(),
            _ => return error(503, "secret_not_configured"),
        };
        // The header is read as a plain string: an unreadable value is simply a wrong secret.
        let presented = req
            .headers()
            .get(supplied::ADAPTER_SECRET_HEADER)
            .ok()
            .flatten()
            .unwrap_or_default();
        if !secret_eq(secret.as_bytes(), presented.as_bytes()) {
            bump(&counters.refused_unauthorized);
            return error(401, "unauthorized");
        }
        if metrics {
            let mut response = Response::from_bytes(
                metrics_json(&[
                    ("admitted", counters.admitted.get()),
                    ("refused_busy", counters.refused_busy.get()),
                    ("refused_unauthorized", counters.refused_unauthorized.get()),
                    (
                        "refused_pre_admission",
                        counters.refused_pre_admission.get(),
                    ),
                    ("wasm_memory_bytes", wasm_memory_bytes()),
                ])
                .into_bytes(),
            )?;
            response
                .headers_mut()
                .set("Content-Type", "application/json")?;
            return Ok(response);
        }
        let budget = match Budget::parse(
            env.var("MAX_CONCURRENT_SCANS")
                .ok()
                .map(|v| v.to_string())
                .as_deref(),
            env.var("MAX_BUFFERED_BYTES")
                .ok()
                .map(|v| v.to_string())
                .as_deref(),
            env.var("MAX_SCAN_LEASE_MS")
                .ok()
                .map(|v| v.to_string())
                .as_deref(),
        ) {
            Some(budget) => budget,
            None => return error(503, "invalid_config"),
        };
        let limits = supplied::source_limits(budget.ceiling);
        let per_scan_buffer = budget.ceiling / budget.concurrency as u64;
        let max_body = supplied::max_body_bytes(limits.max_total_bytes);
        let now = WallClock.now_ms();
        let expires_at = now.saturating_add(budget.lease_ms);

        // The permit comes before any body byte is read, and is held until this function returns.
        let gate = GATE.with(Rc::clone);
        let _permit = match gate.acquire(budget.concurrency, now, budget.lease_ms) {
            Some(permit) => permit,
            None => {
                bump(&counters.refused_busy);
                return error(503, "busy");
            }
        };

        let length = match read_header("content-length", req.headers().get("content-length")) {
            Ok(v) => v,
            Err(rejection) => {
                bump(&counters.refused_pre_admission);
                return reject(rejection);
            }
        };
        if !body_length_ok(length.as_deref(), max_body) {
            bump(&counters.refused_pre_admission);
            return error(413, "body_too_large");
        }
        let upload_ms = UPLOAD_DEADLINE_MS.min(budget.lease_ms);
        let body = match read_upload(&mut req, max_body, upload_ms).await {
            Ok(body) => body,
            Err((status, code)) => {
                bump(&counters.refused_pre_admission);
                return error(status, code);
            }
        };

        // Deadlines are checked after the async read, before any parsing or binding.
        if let Err(rejection) = lease_remaining(expires_at, WallClock.now_ms()) {
            bump(&counters.refused_pre_admission);
            return reject(rejection);
        }
        let parsed = match supplied::parse(&body, limits) {
            Ok(parsed) => parsed,
            Err(rejection) => {
                bump(&counters.refused_pre_admission);
                return reject(rejection);
            }
        };
        drop(body);
        let mut prepared =
            match PreparedSuppliedTaskV1::prepare(parsed.task, parsed.objects, limits) {
                Ok(prepared) => prepared,
                Err(e) => {
                    bump(&counters.refused_pre_admission);
                    let (status, code) = supplied_refusal(&e);
                    return error(status, code);
                }
            };

        // The binding has passed. Count the scan only if the lease still covers it, and count it
        // immediately before the real execution under the remaining lease.
        let remaining = match lease_remaining(expires_at, WallClock.now_ms()) {
            Ok(remaining) => remaining,
            Err(rejection) => {
                bump(&counters.refused_pre_admission);
                return reject(rejection);
            }
        };
        prepared.cap_limits(supplied::caps(remaining, per_scan_buffer));
        bump(&counters.admitted);
        match prepared.execute(&WallClock).await {
            Ok(result) => {
                let json = match serde_json::to_vec(&result) {
                    Ok(json) => json,
                    Err(_) => return error(500, "internal_error"),
                };
                if json.len() > supplied::MAX_RESPONSE_BYTES {
                    return error(413, "response_too_large");
                }
                let mut response = Response::from_bytes(json)?;
                response
                    .headers_mut()
                    .set("Content-Type", "application/json")?;
                Ok(response)
            }
            Err(e) => {
                let (status, code) = supplied_refusal(&e);
                error(status, code)
            }
        }
    }

    /// One request body, read within `max_body` bytes and `deadline_ms` milliseconds. A stalled
    /// client is cut off at the deadline, which releases the permit when the request returns.
    async fn read_upload(
        req: &mut Request,
        max_body: usize,
        deadline_ms: u64,
    ) -> std::result::Result<Vec<u8>, (u16, &'static str)> {
        let mut stream = req
            .stream()
            .map_err(|_| (400, "invalid_supplied_envelope"))?;
        let read = async move {
            let mut body = Vec::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|_| (400, "invalid_supplied_envelope"))?;
                if !body_chunk_ok(body.len(), chunk.len(), max_body) {
                    return Err((413, "body_too_large"));
                }
                body.extend_from_slice(&chunk);
            }
            Ok(body)
        };
        let timer = Delay::from(std::time::Duration::from_millis(deadline_ms));
        match futures::future::select(std::pin::pin!(read), std::pin::pin!(timer)).await {
            futures::future::Either::Left((result, _)) => result,
            futures::future::Either::Right(_) => Err((408, "upload_deadline_exceeded")),
        }
    }

    /// The HTTP status and code for one refused binding or execution. Only `Task` can come from
    /// the executor's identity check; the others are the leaf's shared validation.
    fn supplied_refusal(error: &SuppliedError) -> (u16, &'static str) {
        match error {
            SuppliedError::Unsupported(_) => (400, "unsupported_task_shape"),
            SuppliedError::Mismatch(_) => (422, "supplied_binding_mismatch"),
            SuppliedError::Limit(_) => (413, "supplied_limit_exceeded"),
            SuppliedError::Task(TaskRejected::UnsupportedVersion(_)) => {
                (400, "unsupported_contract_version")
            }
            SuppliedError::Task(TaskRejected::EmptyQueryId | TaskRejected::EmptyTaskId) => {
                (400, "invalid_task_identity")
            }
        }
    }

    struct StopAuthority {
        root: OutputRootV3,
        #[cfg(not(feature = "local-stop"))]
        service: Fetcher,
        #[cfg(feature = "local-stop")]
        store: CountingStore<R2CommitStore>,
    }

    impl StopAuthority {
        fn bind(env: &Env, root: OutputRootV3, _counters: &Counters) -> Option<Self> {
            Some(Self {
                root,
                #[cfg(not(feature = "local-stop"))]
                service: env.service("STOP_STATUS").ok()?,
                #[cfg(feature = "local-stop")]
                store: CountingStore::new(
                    R2CommitStore {
                        bucket: env
                            .bucket("CONTROL")
                            .or_else(|_| env.bucket("OUTPUT"))
                            .ok()?,
                    },
                    _counters.output.clone(),
                ),
            })
        }

        #[cfg(feature = "local-stop")]
        fn check(&self) -> StoreFuture<'_, bool> {
            Box::pin(async {
                Ok(axon_object_commit::read_stop(&self.store, &self.root)
                    .await?
                    .is_some())
            })
        }

        #[cfg(not(feature = "local-stop"))]
        fn check(&self) -> StoreFuture<'_, bool> {
            Box::pin(async {
                use super::pure::{stop_service_reply, STOP_STATUS_WAIT_MS};
                let unknown = || StoreError::Failed {
                    op: "stop_status",
                    key: axon_object_commit::stop_record_key(&self.root),
                    message: "STOP status service returned no timely authoritative status".into(),
                };
                let mut init = RequestInit::new();
                init.with_redirect(RequestRedirect::Manual)
                    .with_cache(CacheMode::NoStore);
                let started = WallClock.now_ms();
                let receive = async {
                    let reply = self
                        .service
                        .fetch("https://stop.internal/v1/status", Some(init))
                        .await
                        .ok()?;
                    let root = reply.headers().get("x-axon-stop-root-v1").ok().flatten()?;
                    Some((reply.status_code(), root))
                };
                let timer = Delay::from(std::time::Duration::from_millis(STOP_STATUS_WAIT_MS));
                stop_service_reply(receive, timer, &self.root, || {
                    WallClock.now_ms().checked_sub(started)
                })
                .await
                .ok_or_else(unknown)
            })
        }
    }

    fn stop_unknown(counters: &Counters) -> Result<Response> {
        bump(&counters.refused_stopped);
        error(503, "stop_unknown")
    }

    async fn stop_refusal(stop: &StopAuthority, counters: &Counters) -> Option<Result<Response>> {
        match stop.check().await {
            Ok(false) => None,
            Ok(true) => {
                bump(&counters.refused_stopped);
                Some(error(503, "stopped"))
            }
            Err(_) => Some(stop_unknown(counters)),
        }
    }

    /// `POST /v3/tasks`: write only under the task's authorized sink through OUTPUT.
    async fn v3_task(
        json: &str,
        env: &Env,
        config: Config,
        expires_at: u64,
        counters: &Counters,
        stop: Option<&StopAuthority>,
    ) -> Result<Response> {
        let mut task = match TaskEnvelopeV3::from_json(json) {
            Ok(task) => task,
            Err(DecodeError::UnsupportedVersion(_)) => {
                return error(400, "unsupported_contract_version")
            }
            Err(_) => return error(400, "invalid_task_json"),
        };
        // As on the native executor: identity, then the output.
        if task.identity.validate().is_err() {
            return error(400, "invalid_task_identity");
        }
        let Some(stop) = stop else {
            return error(503, "output_not_configured");
        };
        let output_store = match env.bucket("OUTPUT") {
            Ok(bucket) => CountingStore::new(R2CommitStore { bucket }, counters.output.clone()),
            Err(_) => return error(503, "output_not_configured"),
        };
        let store = axon_object_commit::StopFencedStore {
            data: &output_store,
            check_stop: || stop.check(),
        };
        let remaining = match lease_remaining(expires_at, WallClock.now_ms()) {
            Ok(remaining) => remaining,
            Err(rejection) => return reject(rejection),
        };
        let share = config.ceiling / config.concurrency as u64;
        let mut max_task_bytes = None;
        if let TaskKindV3::ScanToObjects { scan, sink } = &mut task.task {
            scan.limits.deadline_ms = clamp(scan.limits.deadline_ms, remaining);
            if matches!(
                sink.output,
                OutputKindV3::RowExchange | OutputKindV3::BroadcastExchange
            ) {
                // A row (or broadcast) exchange is never shrunk (its parts depend only on the
                // task): the leaf refuses one over this share.
                max_task_bytes = Some(share);
            } else {
                scan.limits.max_buffered_bytes = clamp(scan.limits.max_buffered_bytes, share);
            }
        }
        let tables = match env.bucket("TABLES") {
            Ok(b) => b,
            Err(_) => return error(503, "invalid_config"),
        };
        let reader = R2Reader {
            bucket: tables,
            verified: Default::default(),
            prefix: config.prefix,
            counts: counters.table.clone(),
        };
        let before = wasm_memory_bytes();
        let outcome = match axon_scan_leaf::execute_scan_to_objects(
            &task,
            &reader,
            &store,
            &stop.root,
            &WallClock,
            ExportOptions {
                // `bytes.to_vec()` for the binding, then the binding's JavaScript copy.
                upload_copies: 2,
                max_task_bytes,
                ..ExportOptions::default()
            },
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(TaskRejectedV3::UnsupportedVersion(_)) => {
                return error(400, "unsupported_contract_version")
            }
            Err(TaskRejectedV3::InvalidIdentity(_)) => return error(400, "invalid_task_identity"),
        };
        let metrics = outcome.metrics.header_json(&[
            ("wasm_memory_before_bytes", before),
            ("wasm_memory_bytes", wasm_memory_bytes()),
        ]);
        let mut response = Response::from_json(&outcome.result)?;
        response
            .headers_mut()
            .set(EXPORT_METRICS_HEADER, &metrics)?;
        Ok(response)
    }
}
