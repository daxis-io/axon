#![cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod pure;
#[cfg(target_arch = "wasm32")]
mod r2_store;
mod small_parquet;

#[cfg(target_arch = "wasm32")]
mod worker_impl {
    mod stream;
    #[cfg(feature = "local-trace")]
    mod trace;

    use super::pure::{
        body_chunk_ok, body_length_ok, clamp, deadline, lease_remaining, metrics_json, read_header,
        secret_eq, stop_source, Config, Gate, Permit, Prefix, Rejection, StopSource, SECRET_HEADER,
    };
    use super::r2_store::R2CommitStore;
    #[cfg(not(feature = "local-stop"))]
    use axon_object_commit::StoreError;
    use axon_object_commit::{
        checksum::sha256_hex, synthetic, CommitStore, CountingStore, OpCounts, PutIfAbsent,
        StoreFuture,
    };
    use axon_scan_leaf::{
        Bytes, Clock, ExportOptions, IoError, RangeFuture, RangeReader, TaskRejected,
        TaskRejectedV3,
    };
    use axon_scan_task::v3::{OutputKindV3, OutputRootV3, TaskEnvelopeV3, TaskKindV3};
    use axon_scan_task::AggFuncV2;
    use axon_scan_task::{DecodeError, ScanTask};
    use std::cell::Cell;
    use std::sync::Arc;
    use std::{ops::Range, rc::Rc};
    use worker::wasm_bindgen::{JsCast, JsValue};
    use worker::wasm_bindgen_futures::JsFuture;
    use worker::*;

    const MAX_BODY: usize = 1024 * 1024;
    /// Contract version 3 tasks (never served on `/scan`).
    const V3_TASKS: &str = "/v3/tasks";
    const V3_COUNT: &str = "/v3/count";
    const COUNT_RESERVATION: &str = "COUNT_READ_RESERVATION_V1";
    /// Out-of-band export metrics (JSON), including WASM linear memory.
    const EXPORT_METRICS_HEADER: &str = "x-axon-export-metrics";
    /// `GET /v1/metrics`: this isolate's counters (authenticated). Each isolate counts only
    /// what it served; hosted totals come from R2's own analytics.
    const METRICS: &str = "/v1/metrics";
    /// How long past its deadline a task may still answer for itself before it is stopped.
    const RELEASE_GRACE_MS: u64 = 250;

    /// This isolate's counters since it started.
    #[derive(Default)]
    struct Counters {
        admitted: Cell<u64>,
        refused_busy: Cell<u64>,
        refused_stopped: Cell<u64>,
        refused_unauthorized: Cell<u64>,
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
    // Diagnostic patch for one admitted task per local isolate only.
    #[cfg(feature = "local-stop")]
    thread_local! { static RANGES: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) }; }
    /// Reads a request or R2 body. worker's `ByteStream` cancels its reader when dropped, and
    /// workerd refuses that from any other request, such as one reclaiming this request's slot.
    /// Dropping this makes no call, so all of it can belong to the reclaimable work.
    struct BodyReader {
        reader: web_sys::ReadableStreamDefaultReader,
        _live: Live,
    }
    impl BodyReader {
        fn new(body: &web_sys::ReadableStream) -> std::result::Result<Self, JsValue> {
            Ok(Self {
                reader: web_sys::ReadableStreamDefaultReader::new(body)?,
                _live: live("reader"),
            })
        }

        async fn next(&self) -> std::result::Result<Option<Vec<u8>>, JsValue> {
            let read = JsFuture::from(self.reader.read()).await?;
            if js_sys::Reflect::get(&read, &"done".into())?.is_truthy() {
                return Ok(None);
            }
            let chunk = js_sys::Reflect::get(&read, &"value".into())?;
            Ok(Some(chunk.dyn_into::<js_sys::Uint8Array>()?.to_vec()))
        }

        /// Gives up on the rest of the body. Only for the request that owns it.
        fn cancel(self) {
            // `JsFuture` handles a rejection even after it is dropped.
            drop(JsFuture::from(self.reader.cancel()));
        }
    }

    struct R2Reader {
        bucket: Bucket,
        verified: synthetic::VerifiedObjects,
        prefix: Prefix,
        counts: Arc<OpCounts>,
        count_read: Option<CountRead>,
        staging: super::small_parquet::Staging,
    }

    struct CountRead {
        file_key: String,
        file_bytes: u64,
        remaining: Cell<u64>,
        deadline_at_ms: u64,
    }

    impl CountRead {
        fn check_deadline(&self) -> std::result::Result<(), String> {
            if WallClock.now_ms() >= self.deadline_at_ms {
                return Err("count read deadline exceeded".into());
            }
            Ok(())
        }

        fn reserve(&self, key: &str, limit: u64) -> std::result::Result<(), String> {
            self.check_deadline()?;
            if key == self.file_key && limit != self.file_bytes {
                return Err("count file size does not match the reservation".into());
            }
            let left = self
                .remaining
                .get()
                .checked_sub(limit)
                .ok_or("count read budget exhausted")?;
            self.remaining.set(left);
            Ok(())
        }
    }

    impl R2Reader {
        async fn bounded_object(
            &self,
            key: String,
            limit: usize,
        ) -> std::result::Result<Vec<u8>, String> {
            // Debit the requested bound even if the R2 call fails or is dropped.
            if let Some(read) = &self.count_read {
                read.reserve(&key, limit as u64)?;
            }
            self.counts.note_get(0);
            let object = self
                .bucket
                .get(&key)
                .range(worker::Range::OffsetWithLength {
                    offset: 0,
                    length: limit as u64,
                })
                .execute()
                .await
                .map_err(|e| e.to_string())?
                .ok_or("missing synthetic object")?;
            if let Some(read) = &self.count_read {
                read.check_deadline()?;
            }
            if object.size() > limit as u64 {
                return Err("synthetic object too large".into());
            }
            let body = object.body().ok_or("missing synthetic body")?;
            let ResponseBody::Stream(body) = body.response_body().map_err(|e| e.to_string())?
            else {
                return Err("synthetic body is not a stream".into());
            };
            let js_error = |e: JsValue| Error::from(e).to_string();
            let reader = BodyReader::new(&body).map_err(js_error)?;
            let mut bytes = Vec::with_capacity(limit);
            while let Some(chunk) = reader.next().await.map_err(js_error)? {
                self.counts.note_read_bytes(chunk.len() as u64);
                if let Some(read) = &self.count_read {
                    if let Err(expired) = read.check_deadline() {
                        reader.cancel();
                        return Err(expired);
                    }
                }
                if chunk.len() > limit - bytes.len() {
                    reader.cancel();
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
                if self
                    .count_read
                    .as_ref()
                    .is_some_and(|read| key != read.file_key)
                {
                    return Err(IoError::new("file outside count read reservation"));
                }
                if key.starts_with(synthetic::NAMESPACE) {
                    return self
                        .verified
                        .range(&key, range, |key, limit| self.bounded_object(key, limit))
                        .await
                        .map_err(IoError::new);
                }
                if self.staging.enabled() {
                    if let Some(data) = self
                        .staging
                        .read(&key, range.clone(), |size| {
                            self.bounded_object(key.clone(), size)
                        })
                        .await
                        .map_err(IoError::new)?
                    {
                        return Ok(Bytes::from(data));
                    }
                }
                let length = range
                    .end
                    .checked_sub(range.start)
                    .filter(|n| *n > 0)
                    .ok_or_else(|| IoError::new("invalid range"))?;
                #[cfg(feature = "local-stop")]
                let read_at = WallClock.now_ms();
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
                #[cfg(feature = "local-stop")]
                RANGES.with(|v| {
                    if v.borrow().len() < 128 {
                        v.borrow_mut()
                            .push(WallClock.now_ms().saturating_sub(read_at));
                    }
                });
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
    #[cfg(feature = "local-trace")]
    use trace::{live, traced, Live};
    #[cfg(not(feature = "local-trace"))]
    struct Live;
    #[cfg(not(feature = "local-trace"))]
    fn live(_kind: &'static str) -> Live {
        Live
    }
    #[cfg(not(feature = "local-trace"))]
    fn traced<F>(work: F) -> F {
        work
    }
    fn sleep_until(at_ms: u64) -> impl std::future::Future<Output = ()> {
        deadline(
            at_ms,
            || WallClock.now_ms(),
            |ms| Delay::from(std::time::Duration::from_millis(ms as u64)),
        )
    }
    /// What an admitted request leaves behind once its handler work is done.
    enum Admitted {
        Reply(Result<Response>),
        /// A scan stream, which goes on using the slot from its response body.
        Stream(Box<dyn FnOnce(Permit) -> Result<Response>>),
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
    async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
        #[cfg(feature = "local-stop")]
        let entered = WallClock.now_ms();
        let path = req.path();
        let stream_started = (path == axon_scan_task::stream::PATH).then(|| WallClock.now_ms());
        let v3 = path == V3_TASKS || path == V3_COUNT;
        if path != "/healthz"
            && path != "/scan"
            && path != METRICS
            && !v3
            && stream_started.is_none()
        {
            return error(404, "not_found");
        }
        if stream_started.is_some()
            && !env
                .var("ENABLE_SCAN_STREAM")
                .is_ok_and(|v| v.to_string() == "1")
        {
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
                    ("slots_reclaimed", GATE.with(|gate| gate.reclaimed())),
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
        let count_reservation = env.var(COUNT_RESERVATION).ok().map(|v| v.to_string());
        if (path == V3_COUNT) != count_reservation.is_some() {
            return error(503, "count_reservation_not_configured");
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
            StopSource::ScanOnly if stream_started.is_none() => None,
            StopSource::ScanOnly => return error(503, "output_not_configured"),
            StopSource::OutputUnbound => return error(503, "output_not_configured"),
            StopSource::Record(root) => match StopAuthority::bind(&env, root, &counters) {
                Some(stop) => Some(stop),
                None => return stop_unknown(&counters),
            },
            StopSource::Unusable(_) => return stop_unknown(&counters),
        };
        if let Some(stop) = &stop {
            if let Some(refused) = stop_refusal(stop, &counters).await {
                return reject(refused);
            }
        }
        let gate = GATE.with(Rc::clone);
        let now = WallClock.now_ms();
        let expires_at = now.saturating_add(config.lease_ms);
        let stop_at = expires_at.saturating_add(RELEASE_GRACE_MS);
        let permit = match gate.acquire(config.concurrency, now, stop_at.saturating_sub(now)) {
            Some(p) => p,
            None => {
                bump(&counters.refused_busy);
                return error(503, "busy");
            }
        };
        bump(&counters.admitted);
        let _handler = live("handler");
        // Everything the request does from here on belongs to the slot.
        let work = async move {
            let body = match read_body(&req, stop.as_ref(), &counters).await {
                Ok(body) => body,
                Err(refused) => return Admitted::Reply(reject(refused)),
            };
            if let Some(started) = stream_started {
                return Admitted::Stream(Box::new(move |permit| {
                    let Some(stop) = stop else {
                        return error(503, "output_not_configured");
                    };
                    stream::respond(&body, started, &env, config, permit, counters, stop)
                }));
            }
            if !v3 {
                return Admitted::Reply(
                    scan_task(&body, &env, config, expires_at, &counters).await,
                );
            }
            #[cfg(feature = "local-stop")]
            RANGES.with(|v| v.borrow_mut().clear());
            let reply = v3_task(
                &body,
                &env,
                config,
                expires_at,
                &counters,
                stop.as_ref(),
                count_reservation.as_deref(),
            )
            .await;
            #[cfg(feature = "local-stop")]
            let reply = reply.and_then(|response| local_timings(response, entered));
            Admitted::Reply(reply)
        };
        match permit.hold(traced(work), sleep_until(stop_at)).await {
            Some((Admitted::Reply(reply), _permit)) => reply,
            Some((Admitted::Stream(respond), permit)) => respond(permit),
            None if stream_started.is_some() => error(408, "deadline_exceeded"),
            None => error(503, "lease_expired"),
        }
    }

    #[cfg(feature = "local-stop")]
    fn local_timings(mut response: Response, entered: u64) -> Result<Response> {
        let wall = WallClock.now_ms().saturating_sub(entered);
        let ranges = RANGES.with(|v| format!("{:?}", v.borrow()));
        let headers = response.headers_mut();
        headers.set("x-local-wall", &wall.to_string())?;
        headers.set("x-local-ranges", &ranges)?;
        Ok(response)
    }

    async fn read_body(
        req: &Request,
        stop: Option<&StopAuthority>,
        counters: &Counters,
    ) -> std::result::Result<String, Rejection> {
        // Admitted: a STOP set while this request waited still refuses it.
        if let Some(stop) = stop {
            if let Some(refused) = stop_refusal(stop, counters).await {
                return Err(refused);
            }
        }
        let length = read_header("content-length", req.headers().get("content-length"))?;
        let too_large = Rejection::new(413, "body_too_large");
        let invalid = Rejection::new(400, "invalid_task_json");
        if !body_length_ok(length.as_deref(), MAX_BODY) {
            return Err(too_large);
        }
        let stream = req.inner().body().ok_or(invalid)?;
        let reader = BodyReader::new(&stream).map_err(|_| invalid)?;
        let mut body = Vec::new();
        while let Some(chunk) = reader.next().await.map_err(|_| invalid)? {
            if !body_chunk_ok(body.len(), chunk.len(), MAX_BODY) {
                reader.cancel();
                return Err(too_large);
            }
            body.extend_from_slice(&chunk);
        }
        String::from_utf8(body).map_err(|_| invalid)
    }

    /// `POST /scan`.
    async fn scan_task(
        json: &str,
        env: &Env,
        config: Config,
        expires_at: u64,
        counters: &Counters,
    ) -> Result<Response> {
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
            count_read: None,
            staging: Default::default(),
        };
        match axon_scan_leaf::execute(&task, &reader, &WallClock).await {
            Ok(result) => Response::from_json(&result),
            Err(TaskRejected::UnsupportedVersion(_)) => error(400, "unsupported_contract_version"),
            Err(TaskRejected::EmptyQueryId | TaskRejected::EmptyTaskId) => {
                error(400, "invalid_task_identity")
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

    async fn stop_refusal(stop: &StopAuthority, counters: &Counters) -> Option<Rejection> {
        let code = match stop.check().await {
            Ok(false) => return None,
            Ok(true) => "stopped",
            Err(_) => "stop_unknown",
        };
        bump(&counters.refused_stopped);
        Some(Rejection::new(503, code))
    }

    // The dedicated leaf accepts exactly the task pinned in its trusted binding.
    // The bytes in the binding are the leaf allocation granted at upstream admission.
    fn count_read(
        profile: &str,
        json: &str,
        task: &TaskEnvelopeV3,
        prefix: &Prefix,
        authorized: &OutputRootV3,
        expires_at: u64,
    ) -> std::result::Result<CountRead, Rejection> {
        let refused = || Rejection::new(403, "count_reservation_mismatch");
        let (digest, bytes) = profile.split_once(':').ok_or_else(refused)?;
        let allowance: u64 = bytes.parse().map_err(|_| refused())?;
        if sha256_hex(json.as_bytes()) != digest || !synthetic::digest(&task.identity.execution_id)
        {
            return Err(refused());
        }
        task.validate().map_err(|_| refused())?;
        let TaskKindV3::ScanToObjects { scan, sink } = &task.task else {
            return Err(refused());
        };
        let [file] = scan.files.as_slice() else {
            return Err(refused());
        };
        let count = scan.aggregate.as_ref().is_some_and(|agg| {
            agg.group_by.is_empty()
                && matches!(agg.aggs.as_slice(), [a] if a.func == AggFuncV2::CountStar && a.alias == "row_count")
        });
        if !count
            || scan.physical_predicate.is_some()
            || scan.residual_filter.is_some()
            || file.deletion_vector.is_some()
            || sink.output != OutputKindV3::AggregateStateExchange
            || scan
                .output_partitioning
                .is_some_and(|p| p.num_partitions != 1)
        {
            return Err(refused());
        }
        axon_scan_leaf::export::check_sink_root(sink, authorized, &scan.table.root_uri)
            .map_err(|_| refused())?;
        let root = axon_scan_task::location::TableRoot::parse(&scan.table.root_uri)
            .map_err(|_| refused())?;
        let file_bytes = file.size;
        let location = root.resolve_file(&file.path).map_err(|_| refused())?;
        let file_key = prefix.key(&location.url).map_err(|_| refused())?;
        if !matches!(synthetic::split(&file_key), Ok(Some((_, _, path))) if path.ends_with(".parquet") && !path.contains('/'))
        {
            return Err(refused());
        }

        let needed = (synthetic::MAX_MANIFEST as u64)
            .checked_add(file_bytes)
            .filter(|needed| *needed <= allowance && file_bytes <= synthetic::MAX_BYTES as u64)
            .ok_or_else(|| Rejection::new(422, "count_read_limit_exceeded"))?;
        let read = CountRead {
            file_key,
            file_bytes,
            remaining: Cell::new(needed),
            deadline_at_ms: task.deadline_at_ms.min(expires_at),
        };
        read.check_deadline()
            .map_err(|_| Rejection::new(408, "count_expired"))?;
        Ok(read)
    }

    /// V3 tasks write only under the task's authorized sink through OUTPUT.
    async fn v3_task(
        json: &str,
        env: &Env,
        config: Config,
        expires_at: u64,
        counters: &Counters,
        stop: Option<&StopAuthority>,
        count_reservation: Option<&str>,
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
        let count_read = if let Some(profile) = count_reservation {
            match count_read(profile, json, &task, &config.prefix, &stop.root, expires_at) {
                Ok(read) => Some(read),
                Err(rejection) => return reject(rejection),
            }
        } else {
            None
        };
        let share = config.ceiling / config.concurrency as u64;
        let mut max_task_bytes = None;
        let mut staging = super::small_parquet::Staging::default();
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
                if count_read.is_none()
                    && sink.output == OutputKindV3::AggregateStateExchange
                    && env
                        .var("AXON_SMALL_PARQUET_READS")
                        .is_ok_and(|v| v.to_string() == "1")
                {
                    let setting = env
                        .var("AXON_SMALL_PARQUET_PROFILE")
                        .ok()
                        .map(|v| v.to_string());
                    staging = super::small_parquet::Profile::parse(setting.as_deref())
                        .and_then(|profile| {
                            super::small_parquet::Staging::plan(
                                &config.prefix,
                                &scan.table.root_uri,
                                &scan.files,
                                share.saturating_sub(scan.limits.max_buffered_bytes),
                                profile,
                            )
                        })
                        .unwrap_or_default();
                }
            }
        }
        let tables = match env.bucket("TABLES") {
            Ok(b) => b,
            Err(_) => return error(503, "invalid_config"),
        };
        if let (Some(profile), Some(read)) = (count_reservation, &count_read) {
            // One slot per execution on this one-leaf route. Attempts and plan changes
            // must never select a new key. Only a positive create permits a body read.
            let key = format!(
                "{}_ops/count-read-v1/{}",
                stop.root.object_prefix(),
                task.identity.execution_id
            );
            if key.len() > axon_scan_task::v3::MAX_KEY_BYTES_V3 {
                return error(503, "count_reservation_not_configured");
            }
            match store
                .put_if_absent(&key, bytes::Bytes::copy_from_slice(profile.as_bytes()))
                .await
            {
                Ok(PutIfAbsent::Created) => {}
                Ok(PutIfAbsent::AlreadyExists(_)) => {
                    return error(409, "count_read_already_claimed")
                }
                Err(_) => return error(503, "count_read_claim_unknown"),
            }
            if read.check_deadline().is_err() {
                return error(408, "count_expired");
            }
        }
        let reader = R2Reader {
            bucket: tables,
            verified: Default::default(),
            prefix: config.prefix,
            counts: counters.table.clone(),
            count_read,
            staging,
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
            ("small_parquet_gets", reader.staging.gets.get()),
            ("small_parquet_bytes", reader.staging.loaded.get()),
            ("small_parquet_hits", reader.staging.hits.get()),
            ("small_parquet_reserved", reader.staging.reserved),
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
