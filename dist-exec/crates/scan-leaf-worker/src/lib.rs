#![cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
mod pure;

#[cfg(target_arch = "wasm32")]
mod worker_impl {
    use super::pure::{clamp, key, secret_eq, within_limit, Gate};
    use axon_scan_leaf::{Bytes, Clock, IoError, RangeFuture, RangeReader};
    use axon_scan_task::{LeafResultV1, ScanTaskV1};
    use futures::StreamExt;
    use std::{ops::Range, rc::Rc};
    use worker::*;

    const MAX_BODY: usize = 1024 * 1024;
    thread_local! { static GATE: Rc<Gate> = Rc::new(Gate::default()); }
    struct R2Reader {
        bucket: Bucket,
        prefix: String,
    }
    impl RangeReader for R2Reader {
        fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a> {
            Box::pin(async move {
                let key = key(&self.prefix, location)
                    .ok_or_else(|| IoError::new("location outside TABLE_URI_PREFIX or invalid"))?;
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
    async fn execute(task: &ScanTaskV1, reader: &R2Reader) -> LeafResultV1 {
        axon_scan_leaf::execute_task(task, reader, &WallClock).await
    }
    fn positive<T: std::str::FromStr + PartialOrd + Default>(
        env: &Env,
        name: &str,
        default: T,
    ) -> Option<T> {
        match env.var(name) {
            Ok(v) => v
                .to_string()
                .parse::<T>()
                .ok()
                .filter(|v| *v > T::default()),
            Err(_) => Some(default),
        }
    }
    fn error(status: u16, code: &str) -> Result<Response> {
        Ok(Response::from_json(&serde_json::json!({"error": code}))?.with_status(status))
    }
    #[event(fetch)]
    async fn fetch(mut req: Request, env: Env, _ctx: Context) -> Result<Response> {
        let path = req.path();
        if path != "/healthz" && path != "/scan" {
            return error(404, "not_found");
        }
        if path == "/healthz" {
            return if req.method() == Method::Get {
                Response::ok("ok")
            } else {
                error(405, "method_not_allowed")
            };
        }
        if req.method() != Method::Post {
            return error(405, "method_not_allowed");
        }
        let secret = match env.secret("LEAF_SHARED_SECRET") {
            Ok(s) if !s.to_string().is_empty() => s.to_string(),
            _ => return error(503, "secret_not_configured"),
        };
        let supplied = req
            .headers()
            .get("x-leaf-shared-secret")?
            .unwrap_or_default();
        if !secret_eq(secret.as_bytes(), supplied.as_bytes()) {
            return error(401, "unauthorized");
        }
        let max_concurrent = match positive(&env, "MAX_CONCURRENT_SCANS", 1usize) {
            Some(v) => v,
            None => return error(503, "invalid_config"),
        };
        let ceiling = match positive(&env, "MAX_BUFFERED_BYTES", 16 * 1024 * 1024u64) {
            Some(v) => v,
            None => return error(503, "invalid_config"),
        };
        if ceiling < max_concurrent as u64 {
            return error(503, "invalid_config");
        }
        let gate = GATE.with(Rc::clone);
        let _permit = match gate.acquire(max_concurrent) {
            Some(p) => p,
            None => {
                let headers = Headers::new();
                headers.set("Retry-After", "1")?;
                return Ok(error(503, "busy")?.with_headers(headers));
            }
        };
        if let Some(length) = req.headers().get("content-length")? {
            if length
                .parse::<usize>()
                .map_or(true, |n| !within_limit(n, MAX_BODY))
            {
                return error(413, "body_too_large");
            }
        }
        let mut stream = req.stream()?;
        let mut body = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if !within_limit(body.len().saturating_add(chunk.len()), MAX_BODY) {
                return error(413, "body_too_large");
            }
            body.extend_from_slice(&chunk);
        }
        let mut task = match std::str::from_utf8(&body)
            .ok()
            .and_then(|s| ScanTaskV1::from_json(s).ok())
        {
            Some(t) => t,
            None => return error(400, "invalid_task_json"),
        };
        task.limits.max_buffered_bytes = clamp(
            task.limits.max_buffered_bytes,
            ceiling / max_concurrent as u64,
        );
        let prefix = match env.var("TABLE_URI_PREFIX") {
            Ok(v) => v.to_string(),
            Err(_) => return error(503, "invalid_config"),
        };
        let bucket = match env.bucket("TABLES") {
            Ok(b) => b,
            Err(_) => return error(503, "invalid_config"),
        };
        let result = execute(&task, &R2Reader { bucket, prefix }).await;
        Response::from_json(&result)
    }
}
