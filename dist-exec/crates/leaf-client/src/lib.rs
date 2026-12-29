mod send_budget;
pub use send_budget::SendBudget;

use axon_scan_task::v3::{TaskEnvelopeV3, TaskKindV3, TaskResultV3};
use axon_scan_task::{LeafResult, LeafResultV1, ScanTask, ScanTaskV1};
use futures::StreamExt;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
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
    #[error("private export HTTP allowance exhausted")]
    SendBudget,
    #[error("response exceeds size limit")]
    ResponseTooLarge,
    #[error("invalid leaf result: {0}")]
    InvalidResult(String),
}
struct Endpoint {
    /// The `POST /scan` URL (versions 1 and 2).
    url: String,
    /// The `POST /v3/tasks` URL (version 3).
    v3_url: String,
    gate: Semaphore,
}

/// The `POST /v3/tasks` route (contract version 3), next to `/scan` under each endpoint.
pub const V3_TASKS_PATH: &str = "/v3/tasks";
/// The response header carrying an executor's out-of-band export metrics (JSON), if any.
pub const EXPORT_METRICS_HEADER: &str = "x-axon-export-metrics";
/// The largest version 3 response accepted: results carry a receipt reference, never rows.
pub const MAX_V3_RESPONSE_BYTES: usize = 64 * 1024;

/// A validated version 3 answer and what came with it.
#[derive(Debug, Clone)]
pub struct V3Response {
    /// The result, validated against the envelope that was sent (its identity: a resend after a
    /// transport failure uses a new invocation id).
    pub result: TaskResultV3,
    /// The executor's `x-axon-export-metrics` header, if it sent one.
    pub export_metrics: Option<String>,
    /// The response body's size: what the coordinator holds per task.
    pub response_bytes: usize,
    /// The `/v3/tasks` URL that answered.
    pub endpoint: String,
}
/// One HTTP dispatch, including a failed request that was retried within the pool.
#[derive(Debug, Clone)]
pub struct EndpointAttempt {
    pub endpoint: String,
    pub wall: Duration,
}

#[cfg(feature = "count-admission-qualification")]
type BindCount =
    dyn Fn(&TaskEnvelopeV3, &[u8]) -> futures::future::BoxFuture<'static, bool> + Send + Sync;

pub struct LeafClient {
    #[cfg(feature = "count-admission-qualification")]
    bind_count: Option<Box<BindCount>>,
    http: reqwest::Client,
    endpoints: Vec<Endpoint>,
    capacity: usize,
    dispatch_slots: Semaphore,
    call_slots: Semaphore,
    secret: reqwest::header::HeaderValue,
    next: AtomicUsize,
    pub timeout_slack: Duration,
    pub max_retries: u32,
    count: Option<CountDispatch>,
    send_budget: Option<Arc<SendBudget>>,
}

struct CountDispatch {
    read_bytes: u64,
    key: ring::hmac::Key,
    owner_sha: String,
    profile_sha: reqwest::header::HeaderValue,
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
        Self::build(endpoints, secret, concurrency, None, None)
    }

    pub fn private_export(
        endpoint: String,
        secret: String,
        concurrency: usize,
        budget: Arc<SendBudget>,
    ) -> Result<Self, ClientError> {
        Self::build(vec![endpoint], secret, concurrency, None, Some(budget))
    }

    /// Private transport to the COUNT adapter, authenticated independently of ordinary leaves.
    pub fn count(
        endpoint: String,
        secret: String,
        read_bytes: u64,
        key_hex: &str,
        owner_sha: String,
        profile_sha: &str,
    ) -> Result<Self, ClientError> {
        let digest = |s: &str| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if read_bytes == 0 || !digest(key_hex) || !digest(&owner_sha) || !digest(profile_sha) {
            return Err(ClientError::InvalidConfig);
        }
        let key = hex::decode(key_hex).map_err(|_| ClientError::InvalidConfig)?;
        Self::build(
            vec![endpoint],
            secret,
            1,
            Some(CountDispatch {
                read_bytes,
                key: ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key),
                owner_sha,
                profile_sha: reqwest::header::HeaderValue::from_str(profile_sha)
                    .map_err(|_| ClientError::InvalidConfig)?,
            }),
            None,
        )
    }

    // The run digest includes the driver's owner token. Only the final wire bytes can be bound.
    #[cfg(feature = "count-admission-qualification")]
    pub fn bind_before_count(&mut self, bind: Box<BindCount>) {
        self.bind_count = Some(bind);
    }

    pub fn count_read_bytes(&self) -> Option<u64> {
        self.count.as_ref().map(|count| count.read_bytes)
    }

    fn build(
        endpoints: Vec<String>,
        secret: String,
        concurrency: usize,
        count: Option<CountDispatch>,
        send_budget: Option<Arc<SendBudget>>,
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
            // Routes live under the endpoint's path (an origin, or a gateway prefix such as
            // `http://host/leaf-1`).
            let base = url.path().trim_end_matches('/').to_string();
            let mut v3 = url.clone();
            url.set_path(&format!("{base}/scan"));
            let path = if count.is_some() {
                "/v3/count"
            } else {
                V3_TASKS_PATH
            };
            v3.set_path(&format!("{base}{path}"));
            pool.push(Endpoint {
                url: url.into(),
                v3_url: v3.into(),
                gate: Semaphore::new(concurrency),
            });
        }
        let mut secret = reqwest::header::HeaderValue::from_str(&secret)
            .map_err(|_| ClientError::InvalidConfig)?;
        secret.set_sensitive(true);
        let mut http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never());
        if send_budget.is_some() {
            http = http.no_proxy().http1_only();
        }
        Ok(Self {
            #[cfg(feature = "count-admission-qualification")]
            bind_count: None,
            http: http.build()?,
            endpoints: pool,
            capacity,
            dispatch_slots: Semaphore::new(capacity),
            call_slots: Semaphore::new(capacity),
            secret,
            next: AtomicUsize::new(0),
            timeout_slack: Duration::from_secs(5),
            max_retries: if count.is_some() || send_budget.is_some() {
                0
            } else {
                3
            },
            count,
            send_budget,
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
        let start = Instant::now();
        let permit = self
            .call_slots
            .acquire()
            .await
            .expect("call admission semaphore is never closed");
        if std::env::var_os("AXON_LOCAL_SPANS").is_some() {
            let native = self.endpoints[0].v3_url.contains("/native/");
            eprintln!("CALL {native} {}", start.elapsed().as_micros());
        }
        permit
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
        if self.count.is_some() {
            return Err(ClientError::InvalidConfig);
        }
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
            let (pool_permit, index, permit) =
                tokio::time::timeout(wait_limit, self.slot(previous))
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

    /// A dispatch permit and an endpoint slot: round robin, and a resend uses a different
    /// endpoint than `previous` when the pool has one.
    async fn slot(
        &self,
        previous: Option<usize>,
    ) -> (SemaphorePermit<'_>, usize, SemaphorePermit<'_>) {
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
    }

    /// Executes a version 3 task on `POST /v3/tasks` and returns the validated result.
    ///
    /// A `503` `busy` answer means the task was refused at admission, so it is resent unchanged.
    /// A transport failure or a `503` `lease_expired` may leave parts of the first copy behind
    /// (or the copy still running), so that resend gets a **new invocation id**
    /// (`<invocation>-r<n>`): copies never write the same keys, and the returned result names
    /// the copy that answered. The call is bounded
    /// by the scan's `deadline_ms` (or what remains until `deadline_at_ms`) plus the timeout
    /// slack.
    pub async fn execute_v3(
        &self,
        task: &TaskEnvelopeV3,
    ) -> Result<(V3Response, Vec<EndpointAttempt>), ClientError> {
        let budget_ms = match &task.task {
            TaskKindV3::ScanToObjects { scan, .. } => scan.limits.deadline_ms,
            TaskKindV3::RunPartition { .. } => task.deadline_at_ms.saturating_sub(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64),
            ),
        };
        let budget = Duration::from_millis(budget_ms);
        tokio::time::timeout(
            budget.saturating_add(self.timeout_slack),
            self.execute_v3_inner(task, budget),
        )
        .await
        .map_err(|_| ClientError::Deadline)?
    }

    async fn execute_v3_inner(
        &self,
        task: &TaskEnvelopeV3,
        mut remaining: Duration,
    ) -> Result<(V3Response, Vec<EndpointAttempt>), ClientError> {
        let max_retries = if self.count.is_some() {
            0
        } else {
            self.max_retries
        };
        let mut dispatches = Vec::new();
        let mut previous = None;
        let mut dispatched = task.clone();
        for resend in 0..=max_retries {
            if remaining.is_zero() {
                return Err(ClientError::Deadline);
            }
            let dispatch_at = Instant::now();
            let (pool_permit, index, permit) =
                tokio::time::timeout(self.timeout_slack, self.slot(previous))
                    .await
                    .map_err(|_| ClientError::Deadline)?;
            previous = Some(index);
            let endpoint = &self.endpoints[index];
            let sent_at = Instant::now();
            let response = self.receive_v3(endpoint, &dispatched).await;
            let wall = sent_at.elapsed();
            drop(permit);
            drop(pool_permit);
            if std::env::var_os("AXON_LOCAL_SPANS").is_some() {
                let native = endpoint.v3_url.contains("/native/");
                let status = response.as_ref().map_or(0, |r| r.0.as_u16());
                eprintln!(
                    "HTTP {native} {} {resend} {status} {} {}",
                    task.identity.execution_id,
                    (sent_at - dispatch_at).as_micros(),
                    wall.as_micros()
                );
            }
            dispatches.push(EndpointAttempt {
                endpoint: endpoint.v3_url.clone(),
                wall,
            });
            remaining = remaining.saturating_sub(wall);
            let retry_after = match response {
                Ok((status, _, metrics, body)) if status.is_success() => {
                    let result = TaskResultV3::from_json(
                        std::str::from_utf8(&body)
                            .map_err(|e| ClientError::InvalidResult(e.to_string()))?,
                    )
                    .map_err(|e| ClientError::InvalidResult(e.to_string()))?;
                    result
                        .validate_for(&dispatched)
                        .map_err(|e| ClientError::InvalidResult(e.to_string()))?;
                    return Ok((
                        V3Response {
                            result,
                            export_metrics: metrics,
                            response_bytes: body.len(),
                            endpoint: endpoint.v3_url.clone(),
                        },
                        dispatches,
                    ));
                }
                Ok((status, retry_after, _, body)) => {
                    let code = serde_json::from_slice::<serde_json::Value>(&body)
                        .ok()
                        .and_then(|v| v.get("error")?.as_str().map(str::to_owned))
                        .unwrap_or_else(|| "invalid_error_response".into());
                    if status != reqwest::StatusCode::SERVICE_UNAVAILABLE
                        || !matches!(code.as_str(), "busy" | "lease_expired")
                        || resend == max_retries
                    {
                        return Err(ClientError::Http {
                            status: status.as_u16(),
                            code,
                        });
                    }
                    if code == "lease_expired" {
                        // The lease may have run out mid-execution, after parts were written:
                        // the resend is a new invocation.
                        dispatched.identity.invocation_id = fresh_invocation_id()?;
                    }
                    // `busy` was refused at admission: the same invocation is resent.
                    retry_after
                }
                Err(ClientError::Transport(e)) if !e.is_builder() && resend < max_retries => {
                    // The copy may still be running: the resend is a new invocation.
                    dispatched.identity.invocation_id = fresh_invocation_id()?;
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
        Err(ClientError::Deadline)
    }

    /// Sign a pre-serialized COUNT request without changing its body.
    pub fn sign_count_request(&self, request: &mut reqwest::Request) -> Result<(), ClientError> {
        let count = self.count.as_ref().ok_or(ClientError::InvalidConfig)?;
        let body = request
            .body()
            .and_then(reqwest::Body::as_bytes)
            .ok_or(ClientError::InvalidConfig)?;
        let mut mac = ring::hmac::Context::with_key(&count.key);
        mac.update(b"axon-count-dispatch-v1\n");
        mac.update(count.owner_sha.as_bytes());
        mac.update(b"\n");
        mac.update(count.profile_sha.as_bytes());
        mac.update(format!("\n{}\n", count.read_bytes).as_bytes());
        mac.update(body);
        let mut signature = reqwest::header::HeaderValue::from_str(&hex::encode(mac.sign()))
            .map_err(|_| ClientError::InvalidConfig)?;
        signature.set_sensitive(true);
        let headers = request.headers_mut();
        headers.insert("x-axon-count-signature-v1", signature);
        headers.insert("x-axon-count-profile-sha256", count.profile_sha.clone());
        headers.insert("x-axon-count-read-bytes", count.read_bytes.into());
        Ok(())
    }

    async fn receive_v3(
        &self,
        endpoint: &Endpoint,
        task: &TaskEnvelopeV3,
    ) -> Result<(reqwest::StatusCode, Option<u64>, Option<String>, Vec<u8>), ClientError> {
        let mut request = self.http.post(&endpoint.v3_url).json(task).build()?;
        if self.count.is_some() {
            self.sign_count_request(&mut request)?;
            #[cfg(feature = "count-admission-qualification")]
            if let Some(bind) = &self.bind_count {
                let bytes = request
                    .body()
                    .and_then(reqwest::Body::as_bytes)
                    .ok_or(ClientError::InvalidConfig)?;
                if !bind(task, bytes).await {
                    return Err(ClientError::InvalidResult("COUNT grant not bound".into()));
                }
                request
                    .headers_mut()
                    .insert("x-axon-count-epoch", 1_u64.into());
                request
                    .headers_mut()
                    .insert("x-axon-count-generation", 1_u64.into());
            }
        } else {
            request
                .headers_mut()
                .insert("x-leaf-shared-secret", self.secret.clone());
        }
        if let Some(budget) = &self.send_budget {
            let length = request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .ok_or(ClientError::InvalidConfig)?
                .len();
            if length > 1024 * 1024
                || !budget.debit(request.url().as_str(), request.headers(), length)
            {
                return Err(ClientError::SendBudget);
            }
        }
        let response = self.http.execute(request).await?;
        let status = response.status();
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let retry_after =
            header(reqwest::header::RETRY_AFTER.as_str()).and_then(|v| v.parse().ok());
        if std::env::var_os("AXON_LOCAL_SPANS").is_some() {
            if let (Some(wall), Some(ranges)) = (header("x-local-wall"), header("x-local-ranges")) {
                eprintln!("LEAF {} {wall} {ranges}", task.identity.execution_id);
            }
        }
        let metrics = header(EXPORT_METRICS_HEADER);
        if response
            .content_length()
            .is_some_and(|n| n > MAX_V3_RESPONSE_BYTES as u64)
        {
            return Err(ClientError::ResponseTooLarge);
        }
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            if chunk.len() > MAX_V3_RESPONSE_BYTES.saturating_sub(body.len()) {
                return Err(ClientError::ResponseTooLarge);
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, retry_after, metrics, body))
    }

    async fn receive(
        &self,
        endpoint: &Endpoint,
        task: &ScanTask,
        max_response_bytes: usize,
    ) -> Result<(reqwest::StatusCode, Option<u64>, Vec<u8>), ClientError> {
        if self.send_budget.is_some() {
            return Err(ClientError::InvalidConfig);
        }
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

/// A fresh invocation id for a resend after an ambiguous failure: `r` and 32 random hex digits
/// (128 bits), so it is valid whatever the original id's length and cannot collide with another
/// caller's invocation on the same fence.
pub fn fresh_invocation_id() -> Result<String, ClientError> {
    let mut random = [0u8; 16];
    getrandom::fill(&mut random).map_err(|e| {
        ClientError::InvalidResult(format!("no randomness for an invocation id: {e}"))
    })?;
    let mut id = String::with_capacity(33);
    id.push('r');
    for b in random {
        id.push_str(&format!("{b:02x}"));
    }
    Ok(id)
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
