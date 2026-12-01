use axon_scan_task::{LeafResultV1, ScanTaskV1};
use futures::StreamExt;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::Semaphore;

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("invalid client configuration")]
    InvalidConfig,
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("leaf returned HTTP {status}: {code}")]
    Http { status: u16, code: String },
    #[error("task deadline elapsed")]
    Deadline,
    #[error("response exceeds size limit")]
    ResponseTooLarge,
    #[error("invalid leaf result: {0}")]
    InvalidResult(String),
}
struct Endpoint {
    url: String,
    gate: Semaphore,
}
pub struct LeafClient {
    http: reqwest::Client,
    endpoints: Vec<Endpoint>,
    capacity: Semaphore,
    secret: reqwest::header::HeaderValue,
    next: AtomicUsize,
    pub timeout_slack: Duration,
    pub max_retries: u32,
}
impl LeafClient {
    pub fn new(
        endpoints: Vec<String>,
        secret: String,
        concurrency: usize,
    ) -> Result<Self, ClientError> {
        if endpoints.is_empty() || secret.is_empty() || concurrency == 0 {
            return Err(ClientError::InvalidConfig);
        }
        let capacity = endpoints
            .len()
            .checked_mul(concurrency)
            .filter(|n| *n <= Semaphore::MAX_PERMITS)
            .ok_or(ClientError::InvalidConfig)?;
        let mut pool = Vec::new();
        for endpoint in endpoints {
            let mut url = reqwest::Url::parse(&endpoint).map_err(|_| ClientError::InvalidConfig)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err(ClientError::InvalidConfig);
            }
            url.set_path("/scan");
            pool.push(Endpoint {
                url: url.into(),
                gate: Semaphore::new(concurrency),
            });
        }
        let mut secret = reqwest::header::HeaderValue::from_str(&secret)
            .map_err(|_| ClientError::InvalidConfig)?;
        secret.set_sensitive(true);
        Ok(Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            endpoints: pool,
            capacity: Semaphore::new(capacity),
            secret,
            next: AtomicUsize::new(0),
            timeout_slack: Duration::from_secs(5),
            max_retries: 3,
        })
    }
    pub async fn execute(&self, task: &ScanTaskV1) -> Result<LeafResultV1, ClientError> {
        let budget = Duration::from_millis(task.limits.deadline_ms);
        let start = tokio::time::Instant::now();
        tokio::time::timeout(
            budget.saturating_add(self.timeout_slack),
            self.execute_inner(task, start, budget),
        )
        .await
        .map_err(|_| ClientError::Deadline)?
    }
    async fn execute_inner(
        &self,
        task: &ScanTaskV1,
        start: tokio::time::Instant,
        budget: Duration,
    ) -> Result<LeafResultV1, ClientError> {
        let max_response_bytes = task
            .limits
            .max_output_bytes
            .saturating_mul(4)
            .saturating_div(3)
            .saturating_add(64 * 1024)
            .clamp(1024 * 1024, 64 * 1024 * 1024) as usize;
        for attempt in 0..=self.max_retries {
            if attempt > 0 && start.elapsed() >= budget {
                return Err(ClientError::Deadline);
            }
            let remaining = budget.saturating_sub(start.elapsed());
            let pool_permit = tokio::time::timeout(remaining, self.capacity.acquire())
                .await
                .map_err(|_| ClientError::Deadline)?
                .map_err(|_| ClientError::InvalidConfig)?;
            let first = self.next.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
            let (endpoint, permit) = (0..self.endpoints.len())
                .find_map(|offset| {
                    let endpoint = &self.endpoints[(first + offset) % self.endpoints.len()];
                    endpoint
                        .gate
                        .try_acquire()
                        .ok()
                        .map(|permit| (endpoint, permit))
                })
                .ok_or(ClientError::InvalidConfig)?;
            let remaining_ms = budget
                .saturating_sub(start.elapsed())
                .as_millis()
                .min(u64::MAX as u128) as u64;
            if remaining_ms == 0 {
                return Err(ClientError::Deadline);
            }
            let mut dispatched = task.clone();
            dispatched.limits.deadline_ms = remaining_ms;
            let response = self
                .http
                .post(&endpoint.url)
                .header("x-leaf-shared-secret", self.secret.clone())
                .json(&dispatched)
                .send()
                .await;
            let response = match response {
                Ok(r) => r,
                Err(e) if e.is_connect() && attempt < self.max_retries => {
                    drop(permit);
                    drop(pool_permit);
                    let delay = Duration::from_millis(100 * (1 << attempt.min(5)))
                        .min(budget.saturating_sub(start.elapsed()));
                    if delay.is_zero() {
                        return Err(ClientError::Deadline);
                    }
                    tokio::time::sleep(delay).await;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            let status = response.status();
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            if response
                .content_length()
                .is_some_and(|n| n > max_response_bytes as u64)
            {
                return Err(ClientError::ResponseTooLarge);
            }
            let mut body = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                if chunk.len() > max_response_bytes.saturating_sub(body.len()) {
                    return Err(ClientError::ResponseTooLarge);
                }
                body.extend_from_slice(&chunk);
            }
            drop(permit);
            drop(pool_permit);
            if !status.is_success() {
                let code = serde_json::from_slice::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
                    .unwrap_or_else(|| "invalid_error_response".into());
                if status == reqwest::StatusCode::SERVICE_UNAVAILABLE
                    && code == "busy"
                    && attempt < self.max_retries
                {
                    let remaining = budget.saturating_sub(start.elapsed());
                    if remaining.is_zero() {
                        return Err(ClientError::Deadline);
                    }
                    let delay = retry_delay(retry_after, attempt, remaining);
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(ClientError::Http {
                    status: status.as_u16(),
                    code,
                });
            }
            let result: LeafResultV1 = serde_json::from_slice(&body)
                .map_err(|e| ClientError::InvalidResult(e.to_string()))?;
            result
                .validate()
                .map_err(|e| ClientError::InvalidResult(e.to_string()))?;
            if result.query_id != task.query_id
                || result.task_id != task.task_id
                || result.attempt != task.attempt
            {
                return Err(ClientError::InvalidResult("identity mismatch".into()));
            }
            return Ok(result);
        }
        unreachable!()
    }
}

fn retry_delay(retry_after: Option<u64>, attempt: u32, remaining: Duration) -> Duration {
    retry_after
        .map(|s| Duration::from_secs(s.min(30)))
        .unwrap_or_else(|| Duration::from_millis(100 * (1 << attempt.min(5))))
        .min(remaining)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_after_is_capped_by_30_seconds_and_remaining_budget() {
        assert_eq!(
            retry_delay(Some(u64::MAX), 0, Duration::from_secs(60)),
            Duration::from_secs(30)
        );
        assert_eq!(
            retry_delay(Some(20), 0, Duration::from_secs(3)),
            Duration::from_secs(3)
        );
    }
}
