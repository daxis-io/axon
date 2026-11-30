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
    secret: String,
    next: AtomicUsize,
    pub max_response_bytes: usize,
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
        Ok(Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            endpoints: pool,
            secret,
            next: AtomicUsize::new(0),
            max_response_bytes: 16 * 1024 * 1024,
            timeout_slack: Duration::from_secs(5),
            max_retries: 3,
        })
    }
    pub async fn execute(&self, task: &ScanTaskV1) -> Result<LeafResultV1, ClientError> {
        for attempt in 0..=self.max_retries {
            let index = self.next.fetch_add(1, Ordering::Relaxed) % self.endpoints.len();
            let endpoint = &self.endpoints[index];
            let permit = endpoint
                .gate
                .acquire()
                .await
                .map_err(|_| ClientError::InvalidConfig)?;
            let response = self
                .http
                .post(&endpoint.url)
                .header("x-leaf-shared-secret", &self.secret)
                .timeout(
                    Duration::from_millis(task.limits.deadline_ms)
                        .saturating_add(self.timeout_slack),
                )
                .json(task)
                .send()
                .await;
            let response = match response {
                Ok(r) => r,
                Err(e) if e.is_connect() && attempt < self.max_retries => {
                    drop(permit);
                    tokio::time::sleep(Duration::from_millis(100 * (1 << attempt.min(5)))).await;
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
                .is_some_and(|n| n > self.max_response_bytes as u64)
            {
                return Err(ClientError::ResponseTooLarge);
            }
            let mut body = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                if chunk.len() > self.max_response_bytes.saturating_sub(body.len()) {
                    return Err(ClientError::ResponseTooLarge);
                }
                body.extend_from_slice(&chunk);
            }
            drop(permit);
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE && attempt < self.max_retries {
                tokio::time::sleep(
                    retry_after
                        .map(Duration::from_secs)
                        .unwrap_or_else(|| Duration::from_millis(100 * (1 << attempt.min(5)))),
                )
                .await;
                continue;
            }
            if !status.is_success() {
                let code = serde_json::from_slice::<serde_json::Value>(&body)
                    .ok()
                    .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
                    .unwrap_or_else(|| "invalid_error_response".into());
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
