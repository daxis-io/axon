//! Loopback-only reservation transport for the native receiver qualification.
use super::{
    count_plan, now_ms, reservation_receipt, sha256_hex, Duration, Entry, HostedCount,
    OutputRootV3, Profile, Rejection, Result, StatusCode,
};
use axon_object_commit::count_store::{
    CallError, CountReply, CountRequest, CountRole, CountStoreClient, CountStoreTransport,
    LoopbackEndpoint, ScopeBinding, BINDING_REQUEST, MAX_REPLY_BYTES, STOP_RELATIVE_KEY,
};

pub(super) struct ScopedAdmission {
    pub(super) bytes: u64,
    planning_cap: u64,
    endpoint: LoopbackEndpoint,
    scope: ScopeBinding,
    root: OutputRootV3,
    owner: String,
    client: reqwest::Client,
}

impl ScopedAdmission {
    pub(super) fn configure(
        profile: &Profile,
        hosted: &HostedCount,
        entries: &[Entry],
        endpoint: &str,
    ) -> Result<Self> {
        let (_, _, bytes) = count_plan(profile, entries, hosted.planning_read_bytes)?;
        let root = OutputRootV3::parse(&hosted.output_root)?;
        if !root.url().starts_with("r2://") || root.url() != hosted.output_root {
            return Err("scoped COUNT requires a canonical R2 output root".into());
        }
        Ok(Self {
            bytes,
            planning_cap: hosted.planning_read_bytes,
            endpoint: LoopbackEndpoint::parse(endpoint)?,
            scope: ScopeBinding::new(
                CountRole::Coordinator,
                &root.object_prefix(),
                &profile.binding.execution_id,
            )?,
            root,
            owner: sha256_hex(profile.binding.enforcement_owner.as_bytes()),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(2))
                .build()?,
        })
    }

    pub(super) async fn reserve(
        &self,
        profile_sha: &str,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), Rejection> {
        tokio::time::timeout_at(deadline, self.preflight())
            .await
            .map_err(|_| Rejection::DeadlineExceeded)??;
        if tokio::time::Instant::now() >= deadline || now_ms() >= deadline_at_ms {
            return Err(Rejection::DeadlineExceeded);
        }
        let receipt =
            reservation_receipt(profile_sha, deadline_at_ms, self.bytes, self.planning_cap)?;
        let len = receipt.len() as u64;
        let request = CountRequest::Create {
            key: format!(
                "_ops/count-admission-v1/{}/{}",
                self.owner,
                self.scope.execution_id()
            ),
            body: receipt.into(),
        };
        // Cancellation after starting the create cannot tell us whether the authority dispatched it.
        let reply =
            tokio::time::timeout_at(deadline, self.post(request.to_wire(), MAX_REPLY_BYTES))
                .await
                .map_err(|_| Rejection::OutcomeUnknown)?
                .map_err(|_| Rejection::OutcomeUnknown)?;
        match CountReply::from_wire(request.op(), &reply) {
            Ok(CountReply::Created {
                size,
                etag: Some(etag),
            }) if size == len
                && etag.len() == 32
                && etag.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) =>
            {
                Ok(())
            }
            Ok(CountReply::Conflict { .. } | CountReply::Duplicate { .. }) => {
                Err(Rejection::ExecutionUsed)
            }
            Ok(CountReply::Stopped) => Err(Rejection::Stopped),
            Ok(CountReply::Rejected { reason, .. }) if reason == "scope_mismatch" => {
                Err(Rejection::ScopeMismatch)
            }
            Ok(CountReply::Rejected { reason, .. }) if reason == "deadline" => {
                Err(Rejection::DeadlineExceeded)
            }
            Ok(CountReply::Rejected { .. } | CountReply::StopUnknown) => {
                Err(Rejection::ScopedAdmissionRefused)
            }
            _ => Err(Rejection::OutcomeUnknown),
        }
    }

    async fn preflight(&self) -> std::result::Result<(), Rejection> {
        let reply = self
            .post(BINDING_REQUEST.to_vec(), 4096)
            .await
            .map_err(|_| Rejection::ScopedAdmissionRefused)?;
        let bound =
            ScopeBinding::from_wire(&reply).map_err(|_| Rejection::ScopedAdmissionRefused)?;
        let transport = ScopedStopTransport {
            config: self,
            bound,
        };
        let store = CountStoreClient::new_expecting(transport, &self.scope)
            .map_err(|_| Rejection::ScopeMismatch)?;
        match axon_object_commit::read_stop(&store, &self.root).await {
            Ok(Some(_)) => Err(Rejection::Stopped),
            Ok(None) => Ok(()),
            Err(_) => Err(Rejection::ScopedAdmissionRefused),
        }
    }

    async fn post(&self, body: Vec<u8>, limit: usize) -> std::result::Result<Vec<u8>, CallError> {
        let lost = |error: reqwest::Error| CallError::Lost(error.to_string());
        let mut response = self
            .client
            .post(self.endpoint.url())
            .header("content-type", "application/json")
            .header("x-axon-count-root", self.scope.root())
            .header("x-axon-count-execution", self.scope.execution_id())
            .header("x-axon-count-owner", &self.owner)
            .body(body)
            .send()
            .await
            .map_err(lost)?;
        if response.status() != StatusCode::OK
            || response
                .content_length()
                .is_some_and(|size| size > limit as u64)
        {
            return Err(CallError::Lost(
                "scoped Store status or reply length".into(),
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(lost)? {
            if chunk.len() > limit - bytes.len() {
                return Err(CallError::Lost(
                    "scoped Store reply exceeded its bound".into(),
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

struct ScopedStopTransport<'a> {
    config: &'a ScopedAdmission,
    bound: ScopeBinding,
}

type ScopedCall<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = std::result::Result<CountReply, CallError>> + Send + 'a>,
>;

impl CountStoreTransport for ScopedStopTransport<'_> {
    fn binding(&self) -> &ScopeBinding {
        &self.bound
    }

    fn call<'a>(&'a self, request: &'a CountRequest) -> ScopedCall<'a> {
        Box::pin(async move {
            if !matches!(request, CountRequest::Get { key } if key == STOP_RELATIVE_KEY) {
                return Err(CallError::NotSent(
                    "only the scoped STOP read is wired".into(),
                ));
            }
            let bytes = self.config.post(request.to_wire(), MAX_REPLY_BYTES).await?;
            CountReply::from_wire(request.op(), &bytes)
                .map_err(|error| CallError::BadReply(error.to_string()))
        })
    }
}
