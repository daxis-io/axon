#![cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod pure;
#[cfg(target_arch = "wasm32")]
mod r2_store;

#[cfg(target_arch = "wasm32")]
mod worker_impl {
    use super::pure::{
        body_chunk_ok, body_length_ok, clamp, lease_remaining, output_setting, read_header,
        secret_eq, Config, Gate, Prefix, Rejection, SECRET_HEADER,
    };
    use super::r2_store::R2CommitStore;
    use axon_scan_leaf::{
        Bytes, Clock, ExportOptions, IoError, RangeFuture, RangeReader, TaskRejected,
        TaskRejectedV3,
    };
    use axon_scan_task::v3::{OutputKindV3, TaskEnvelopeV3, TaskKindV3};
    use axon_scan_task::{DecodeError, ScanTask};
    use futures::StreamExt;
    use std::{ops::Range, rc::Rc};
    use worker::*;

    const MAX_BODY: usize = 1024 * 1024;
    /// Contract version 3 tasks (never served on `/scan`).
    const V3_TASKS: &str = "/v3/tasks";
    /// Out-of-band export metrics (JSON), including WASM linear memory.
    const EXPORT_METRICS_HEADER: &str = "x-axon-export-metrics";

    /// The WASM linear memory size in bytes: it only grows, so it is the isolate's high-water
    /// mark.
    fn wasm_memory_bytes() -> u64 {
        (core::arch::wasm32::memory_size(0) as u64) * 65_536
    }
    thread_local! { static GATE: Rc<Gate> = Rc::new(Gate::default()); }
    struct R2Reader {
        bucket: Bucket,
        prefix: Prefix,
    }
    impl RangeReader for R2Reader {
        fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
            Box::pin(async move {
                let key = self.prefix.key(location).map_err(|e| {
                    IoError::new(format!("location refused by TABLE_URI_PREFIX: {e}"))
                })?;
                let length = range
                    .end
                    .checked_sub(range.start)
                    .filter(|n| *n > 0)
                    .ok_or_else(|| IoError::new("invalid range"))?;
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
                let bytes = object
                    .body()
                    .ok_or_else(|| IoError::new("object body missing"))?
                    .bytes()
                    .await
                    .map_err(|e| IoError::new(e.to_string()))?;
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
        let path = req.path();
        let v3 = path == V3_TASKS;
        if path != "/healthz" && path != "/scan" && !v3 {
            return error(404, "not_found");
        }
        if path == "/healthz" {
            return if req.method() == Method::Get {
                Response::ok("ok")
            } else {
                method_not_allowed("GET")
            };
        }
        if req.method() != Method::Post {
            return method_not_allowed("POST");
        }
        let secret = match env.secret("LEAF_SHARED_SECRET") {
            Ok(s) if !s.to_string().is_empty() => s.to_string(),
            _ => return error(503, "secret_not_configured"),
        };
        let supplied = match read_header(SECRET_HEADER, req.headers().get(SECRET_HEADER)) {
            Ok(value) => value.unwrap_or_default(),
            Err(rejection) => return reject(rejection),
        };
        if !secret_eq(secret.as_bytes(), supplied.as_bytes()) {
            return error(401, "unauthorized");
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
        let gate = GATE.with(Rc::clone);
        let expires_at = WallClock.now_ms().saturating_add(config.lease_ms);
        let _permit = match gate.acquire(config.concurrency, WallClock.now_ms(), config.lease_ms) {
            Some(p) => p,
            None => return error(503, "busy"),
        };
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
            return v3_task(json, &env, config, expires_at).await;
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
            prefix: config.prefix,
        };
        match axon_scan_leaf::execute(&task, &reader, &WallClock).await {
            Ok(result) => Response::from_json(&result),
            Err(TaskRejected::UnsupportedVersion(_)) => error(400, "unsupported_contract_version"),
            Err(TaskRejected::EmptyQueryId | TaskRejected::EmptyTaskId) => {
                error(400, "invalid_task_identity")
            }
        }
    }

    /// `POST /v3/tasks`: one contract version 3 `ScanToObjects` task. It reads through `TABLES`
    /// under `TABLE_URI_PREFIX` and writes parts, manifest pages and the receipt through the
    /// `OUTPUT` binding under `OUTPUT_URI_PREFIX` (which must not overlap the tables). The answer
    /// is a `TaskResultV3` holding only the receipt reference; `x-axon-export-metrics` reports
    /// the sink and WASM memory out of band.
    async fn v3_task(json: &str, env: &Env, config: Config, expires_at: u64) -> Result<Response> {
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
        let output = env.var("OUTPUT_URI_PREFIX").ok().map(|v| v.to_string());
        let root = match output_setting(output.as_deref(), &config.prefix) {
            Ok(root) => root,
            Err(rejection) => return reject(rejection),
        };
        let store = match env.bucket("OUTPUT") {
            Ok(bucket) => R2CommitStore { bucket },
            Err(_) => return error(503, "output_not_configured"),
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
            prefix: config.prefix,
        };
        let before = wasm_memory_bytes();
        let outcome = match axon_scan_leaf::execute_scan_to_objects(
            &task,
            &reader,
            &store,
            &root,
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
