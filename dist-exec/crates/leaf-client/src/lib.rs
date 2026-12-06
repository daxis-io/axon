use axon_scan_task::{LeafResult, LeafResultV1, ScanTask, ScanTaskV1};
use futures::StreamExt;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::Instant,
};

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
/// One HTTP dispatch, including a failed request that was retried within the pool.
#[derive(Debug, Clone)]
pub struct EndpointAttempt {
    pub endpoint: String,
    pub wall: Duration,
}

pub struct LeafClient {
    http: reqwest::Client,
    endpoints: Vec<Endpoint>,
    capacity: usize,
    dispatch_slots: Semaphore,
    call_slots: Semaphore,
    secret: reqwest::header::HeaderValue,
    next: AtomicUsize,
    pub timeout_slack: Duration,
    pub max_retries: u32,
}
impl std::fmt::Debug for LeafClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LeafClient")
            .field("endpoint_count", &self.endpoints.len())
            .finish_non_exhaustive()
    }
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
                || !url.username().is_empty()
                || url.password().is_some()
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
                // Count every resend against this client's retry limit.
                .retry(reqwest::retry::never())
                .build()?,
            endpoints: pool,
            capacity,
            dispatch_slots: Semaphore::new(capacity),
            call_slots: Semaphore::new(capacity),
            secret,
            next: AtomicUsize::new(0),
            timeout_slack: Duration::from_secs(5),
            max_retries: 3,
        })
    }
    /// Total configured capacity across all endpoints, not the number of free slots.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Reserves admission for one client call before its timeout starts. Callers doing
    /// fan-out can opt in to this gate across queries sharing this pool. It is separate
    /// from the dispatch permits acquired inside the client.
    pub async fn acquire_call_slot(&self) -> SemaphorePermit<'_> {
        self.call_slots
            .acquire()
            .await
            .expect("call admission semaphore is never closed")
    }

    pub async fn execute(&self, task: &ScanTaskV1) -> Result<LeafResultV1, ClientError> {
        match self.execute_task(&ScanTask::V1(task.clone())).await? {
            LeafResult::V1(result) => Ok(result),
            LeafResult::V2(_) => unreachable!("execute_task checks the result version"),
        }
    }

    /// Executes either wire contract, returning a result in the task's version.
    pub async fn execute_task(&self, task: &ScanTask) -> Result<LeafResult, ClientError> {
        self.execute_with_attempts(task)
            .await
            .map(|(result, _)| result)
    }

    /// Returns the validated result and HTTP dispatches, including resends. The call is
    /// bounded by the task deadline plus timeout slack. Pool waits spend slack, not the scan
    /// and retry budget.
    pub async fn execute_with_attempts(
        &self,
        task: &ScanTask,
    ) -> Result<(LeafResult, Vec<EndpointAttempt>), ClientError> {
        let budget = Duration::from_millis(task.deadline_ms());
        tokio::time::timeout(
            budget.saturating_add(self.timeout_slack),
            self.execute_inner(task, budget),
        )
        .await
        .map_err(|_| ClientError::Deadline)?
    }

    async fn execute_inner(
        &self,
        task: &ScanTask,
        mut remaining: Duration,
    ) -> Result<(LeafResult, Vec<EndpointAttempt>), ClientError> {
        let max_output_bytes = match task {
            ScanTask::V1(t) => t.limits.max_output_bytes,
            ScanTask::V2(t) => t.limits.max_output_bytes,
        };
        let max_response_bytes = max_output_bytes
            .saturating_mul(4)
            .saturating_div(3)
            .saturating_add(64 * 1024)
            .clamp(1024 * 1024, 64 * 1024 * 1024) as usize;
        let mut dispatches = Vec::new();
        let mut previous = None;
        let mut queue_slack = self.timeout_slack;
        let mut dispatched = task.clone();
        // Whether the previous request failed in transport (no complete response).
        let mut after_transport_failure = false;
        for resend in 0..=self.max_retries {
            // Remaining time excludes waits for a pool slot, including on retries.
            let mut remaining_ms = remaining.as_millis() as u64;
            if remaining_ms == 0 {
                return Err(ClientError::Deadline);
            }
            // Pool waits spend slack, not the scan budget, except that a resend after a
            // transport failure may also wait on the scan budget it did not use: otherwise one
            // unreachable endpoint fails the call whenever the others are busy for longer than
            // the slack (for example with slow tasks).
            let wait_limit = if after_transport_failure {
                queue_slack.saturating_add(remaining)
            } else {
                queue_slack
            };
            let queued_at = Instant::now();
            let (pool_permit, index, permit) = tokio::time::timeout(wait_limit, async {
                let pool_permit = self
                    .dispatch_slots
                    .acquire()
                    .await
                    .expect("dispatch semaphore is never closed");
                let count = self.endpoints.len();
                let first = previous.map_or_else(
                    || self.next.fetch_add(1, Ordering::Relaxed) % count,
                    |index| (index + 1) % count,
                );
                // A resend uses a different endpoint when the pool has one.
                let choices = count - usize::from(previous.is_some() && count > 1);
                let available = (0..choices).find_map(|offset| {
                    let index = (first + offset) % count;
                    self.endpoints[index]
                        .gate
                        .try_acquire()
                        .ok()
                        .map(|permit| (index, permit))
                });
                let (index, permit) = match available {
                    Some(slot) => slot,
                    None => (
                        first,
                        self.endpoints[first]
                            .gate
                            .acquire()
                            .await
                            .expect("endpoint semaphores are never closed"),
                    ),
                };
                (pool_permit, index, permit)
            })
            .await
            .map_err(|_| ClientError::Deadline)?;
            let waited = queued_at.elapsed();
            if after_transport_failure && waited > queue_slack {
                // This resend waited beyond the slack, on the scan budget.
                remaining = remaining.saturating_sub(waited - queue_slack);
                remaining_ms = remaining.as_millis() as u64;
                if remaining_ms == 0 {
                    return Err(ClientError::Deadline);
                }
            }
            queue_slack = queue_slack.saturating_sub(waited);
            previous = Some(index);
            let endpoint = &self.endpoints[index];

            dispatched.set_deadline_ms(remaining_ms);
            let sent_at = Instant::now();
            let response = self
                .receive(endpoint, &dispatched, max_response_bytes)
                .await;
            let wall = sent_at.elapsed();
            drop(permit);
            drop(pool_permit);
            dispatches.push(EndpointAttempt {
                endpoint: endpoint.url.clone(),
                wall,
            });
            remaining = remaining.saturating_sub(wall);

            after_transport_failure = matches!(response, Err(ClientError::Transport(_)));
            let retry_after = match response {
                Ok((status, _, body)) if status.is_success() => {
                    return Ok((decode_result(task, &body)?, dispatches));
                }
                Ok((status, retry_after, body)) => {
                    let code = serde_json::from_slice::<serde_json::Value>(&body)
                        .ok()
                        .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
                        .unwrap_or_else(|| "invalid_error_response".into());
                    if status != reqwest::StatusCode::SERVICE_UNAVAILABLE
                        || code != "busy"
                        || resend == self.max_retries
                    {
                        return Err(ClientError::Http {
                            status: status.as_u16(),
                            code,
                        });
                    }
                    retry_after
                }
                // No complete response arrived. The scan is read-only, and a resend
                // preserves the contract attempt. Builder errors never dispatched a scan.
                Err(ClientError::Transport(e)) if !e.is_builder() && resend < self.max_retries => {
                    None
                }
                Err(error) => return Err(error),
            };
            if remaining.is_zero() {
                return Err(ClientError::Deadline);
            }
            let backoff_at = Instant::now();
            tokio::time::sleep(retry_delay(retry_after, resend, remaining)).await;
            remaining = remaining.saturating_sub(backoff_at.elapsed());
        }
        unreachable!()
    }

    async fn receive(
        &self,
        endpoint: &Endpoint,
        task: &ScanTask,
        max_response_bytes: usize,
    ) -> Result<(reqwest::StatusCode, Option<u64>, Vec<u8>), ClientError> {
        let response = self
            .http
            .post(&endpoint.url)
            .header("x-leaf-shared-secret", self.secret.clone())
            .json(task)
            .send()
            .await?;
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
        Ok((status, retry_after, body))
    }
}

fn decode_result(task: &ScanTask, body: &[u8]) -> Result<LeafResult, ClientError> {
    let result = match task {
        ScanTask::V1(_) => serde_json::from_slice(body).map(LeafResult::V1),
        ScanTask::V2(_) => serde_json::from_slice(body).map(LeafResult::V2),
    }
    .map_err(|e| ClientError::InvalidResult(e.to_string()))?;
    result
        .validate()
        .map_err(|e| ClientError::InvalidResult(e.to_string()))?;
    if result.query_id() != task.query_id()
        || result.task_id() != task.task_id()
        || result.attempt() != task.attempt()
    {
        return Err(ClientError::InvalidResult("identity mismatch".into()));
    }
    Ok(result)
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
