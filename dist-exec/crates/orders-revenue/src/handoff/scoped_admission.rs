//! Loopback-only Store transport for the native receiver qualification.
use super::{
    capture_count, count_plan, count_query, json, now_ms, reservation_receipt, sha256_hex, Arc,
    Catalog, CountingObjectStore, Entry, HostedCount, InMemory, Ingress, IntoResponse, Json,
    OutputRootV3, PlanDefaults, Profile, Rejection, Response, Result, StatusCode, TableOps,
};
use axon_object_commit::count_store::{
    CallError, CountReply, CountRequest, CountRole, CountStoreClient, CountStoreTransport,
    LoopbackEndpoint, ScopeBinding, BINDING_REQUEST, MAX_REPLY_BYTES, STOP_RELATIVE_KEY,
};

#[derive(Clone)]
pub(super) struct ScopedAdmission {
    pub(super) bytes: u64,
    planning_cap: u64,
    capture_prefix: Option<String>,
    manifest_sha256: String,
    endpoint: LoopbackEndpoint,
    scope: ScopeBinding,
    root: OutputRootV3,
    owner: String,
    marker_owner: Option<String>,
    control_bucket: String,
    client: reqwest::Client,
    executor: Option<axon_dist_harness::Executor>,
}

impl ScopedAdmission {
    pub(super) fn configure(
        profile: &Profile,
        hosted: &HostedCount,
        entries: &[Entry],
        endpoint: &str,
        marker_owner: Option<String>,
        capture: bool,
    ) -> Result<Self> {
        let (prefix, _, bytes) = count_plan(profile, entries, hosted.planning_read_bytes)?;
        let root = OutputRootV3::parse(&hosted.output_root)?;
        if !root.url().starts_with("r2://") || root.url() != hosted.output_root {
            return Err("scoped COUNT requires a canonical R2 output root".into());
        }
        if marker_owner
            .as_ref()
            .is_some_and(|owner| !axon_object_commit::synthetic::digest(owner))
        {
            return Err("scoped COUNT requires a pinned 64-hex marker owner".into());
        }
        if capture && marker_owner.is_none() {
            return Err("scoped COUNT capture requires the marker owner".into());
        }
        Ok(Self {
            bytes,
            capture_prefix: capture.then_some(prefix),
            manifest_sha256: profile.binding.manifest_sha256.clone(),
            planning_cap: hosted.planning_read_bytes,
            endpoint: LoopbackEndpoint::parse(endpoint)?,
            scope: ScopeBinding::new(
                CountRole::Coordinator,
                &root.object_prefix(),
                &profile.binding.execution_id,
            )?,
            root,
            owner: sha256_hex(profile.binding.enforcement_owner.as_bytes()),
            marker_owner,
            control_bucket: hosted.control_bucket.clone(),
            executor: None,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
        })
    }

    pub(super) fn with_execution(
        mut self,
        deployment: axon_front_door::deploy::Lookup<'_>,
        profile_sha: &str,
    ) -> Result<Self> {
        if !self.capture_enabled() {
            return Err("scoped COUNT execution probe requires capture".into());
        }
        let endpoint = |key| -> Result<String> {
            let base = deployment(key).ok_or("missing loopback task endpoint")?;
            let addr = LoopbackEndpoint::parse(&format!("{base}/v1/count-store"))?.addr();
            Ok(format!("http://{addr}"))
        };
        let secret = deployment("LEAF_SHARED_SECRET").ok_or("missing task secret")?;
        let dispatch_key =
            deployment("COUNT_DISPATCH_HMAC_KEY").ok_or("missing COUNT dispatch key")?;
        let leaf_pool = axon_leaf_client::LeafClient::count(
            endpoint("LEAF_ENDPOINTS")?,
            secret.clone(),
            self.bytes - self.planning_cap,
            &dispatch_key,
            self.owner.clone(),
            profile_sha,
        )?;
        let mut native_pool =
            axon_leaf_client::LeafClient::new(vec![endpoint("NATIVE_ENDPOINTS")?], secret, 1)?;
        native_pool.max_retries = 0;
        self.executor = Some(axon_dist_harness::Executor::Http {
            leaf_pool: Arc::new(leaf_pool),
            native_pool: Some(Arc::new(native_pool)),
        });
        Ok(self)
    }

    pub(super) async fn qualify(
        &self,
        profile_sha: &str,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), Rejection> {
        let bound = self.reserve(profile_sha, deadline_at_ms, deadline).await?;
        let Some(owner) = &self.marker_owner else {
            return Ok(());
        };
        let store = CountStoreClient::new_expecting(
            ScopedTransport {
                config: self.clone(),
                bound,
                execution_nonce: None,
            },
            &self.scope,
        )
        .map_err(|_| Rejection::ScopeMismatch)?;
        let id = self.scope.execution_id();
        tokio::time::timeout_at(deadline, async {
            self.mark(&store, owner).await?;
            // This branch cannot start an execution. Only the scoped authority may authorize
            // the DELETE and release CAS, and it requires the create to have settled first.
            match axon_object_commit::unmark_running(&store, &self.root, id, owner).await {
                Ok(true) => Ok(()),
                _ => Err(Rejection::OutcomeUnknown),
            }
        })
        .await
        .map_err(|_| Rejection::OutcomeUnknown)?
    }

    async fn mark(
        &self,
        store: &CountStoreClient<ScopedTransport>,
        owner: &str,
    ) -> std::result::Result<(), Rejection> {
        let id = self.scope.execution_id();
        let execution_root = axon_front_door::run::execution_root(&self.root, id)
            .map_err(|_| Rejection::ScopedAdmissionRefused)?;
        let marker = axon_object_commit::RunningMarkerV1 {
            version: 1,
            execution_id: id.into(),
            execution_root: execution_root.url(),
            owner: owner.into(),
            at_ms: now_ms(),
        };
        axon_object_commit::mark_running(store, &self.root, &marker)
            .await
            .map_err(|_| Rejection::OutcomeUnknown)
    }

    pub(super) fn capture_enabled(&self) -> bool {
        self.capture_prefix.is_some()
    }

    pub(super) async fn capture(
        &self,
        ingress: &Ingress,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Response, Rejection> {
        let profile = &ingress.profile;
        let binding = &profile.binding;
        let owner = self
            .marker_owner
            .as_deref()
            .ok_or(Rejection::ScopedAdmissionRefused)?;
        let prefix = self
            .capture_prefix
            .as_deref()
            .ok_or(Rejection::ScopedAdmissionRefused)?;
        let bound = self
            .reserve(&ingress.profile_sha, deadline_at_ms, deadline)
            .await?;
        let store = CountStoreClient::new_expecting(
            ScopedTransport {
                config: self.clone(),
                bound: bound.clone(),
                execution_nonce: None,
            },
            &self.scope,
        )
        .map_err(|_| Rejection::ScopeMismatch)?;
        let nonce = super::Uuid::new_v4().simple().to_string();
        let identity = json!({
            "nonce": nonce,
            "manifest_sha256": binding.manifest_sha256,
            "deadline_at_ms": deadline_at_ms,
            "receipt_sha256": sha256_hex(&reservation_receipt(
                &ingress.profile_sha, deadline_at_ms, self.bytes, self.planning_cap,
            )?),
        });
        tokio::time::timeout_at(deadline, self.mark(&store, owner))
            .await
            .map_err(|_| Rejection::OutcomeUnknown)??;
        if tokio::time::Instant::now() >= deadline || now_ms() >= deadline_at_ms {
            self.reconcile("capture_abandon", &identity).await?;
            self.reconcile("capture_release", &identity).await?;
            return Err(Rejection::DeadlineExceeded);
        }
        let begun =
            match tokio::time::timeout_at(deadline, self.capture_phase("capture_begin", &identity))
                .await
            {
                Ok(Ok(begun)) => begun,
                _ => {
                    // Reconciliation may observe a durable refusal. An absent or pending row
                    // cannot authorize release after an ambiguous begin.
                    self.reconcile("capture_release", &identity).await?;
                    return Err(Rejection::ScopedAdmissionRefused);
                }
            };
        if !begun {
            self.reconcile("capture_release", &identity).await?;
            return Err(Rejection::ScopedAdmissionRefused);
        }

        // The request can time out while this actor owns the grant. Join every read and planning
        // future before closing it, so a dropped HTTP future cannot release active work.
        let result = async {
            if !tokio::time::timeout_at(deadline, self.capture_phase("capture_check", &identity))
                .await
                .map_err(|_| Rejection::DeadlineExceeded)??
                || now_ms() >= deadline_at_ms
            {
                return Err(Rejection::DeadlineExceeded);
            }

            let ops = Arc::new(TableOps::default());
            let memory = Arc::new(CountingObjectStore::bounded_capture(
                Arc::new(InMemory::new()),
                ops.clone(),
                self.planning_cap,
                deadline_at_ms,
            ));
            let frozen = Arc::new(object_store::prefix::PrefixStore::new(
                memory.clone(),
                prefix,
            ));
            let snapshot = capture_count(
                profile,
                &ingress.manifest,
                deadline_at_ms,
                &memory,
                &ops,
                frozen,
                self.planning_cap,
            )
            .await?;
            if !tokio::time::timeout_at(deadline, self.capture_phase("capture_check", &identity))
                .await
                .map_err(|_| Rejection::DeadlineExceeded)??
                || now_ms() >= deadline_at_ms
            {
                return Err(Rejection::DeadlineExceeded);
            }
            let store: Arc<dyn object_store::ObjectStore> = memory;
            let catalog = Catalog::parse(&format!("orders={}", binding.table_uri))
                .map_err(|_| Rejection::ScopeMismatch)?;
            let root = axon_front_door::run::execution_root(&self.root, &binding.execution_id)
                .map_err(|_| Rejection::ScopeMismatch)?;
            let execution = binding.execution_id.clone();
            let query = count_query(binding.delta_version);
            let runtime = tokio::runtime::Handle::current();
            // The planner's future has the same Send limitation as in the front door.
            let planning_store = store.clone();
            let planner_runtime = runtime.clone();
            let (planned, plan) = tokio::task::spawn_blocking(move || {
                planner_runtime.block_on(axon_front_door::plan::plan(
                    &query,
                    &execution,
                    &catalog,
                    &planning_store,
                    &root.url(),
                    &PlanDefaults::default(),
                    deadline_at_ms.saturating_sub(now_ms()),
                ))
            })
            .await
            .map_err(|_| Rejection::ExecutionFailed)?
            .map_err(|_| {
                if now_ms() >= deadline_at_ms {
                    Rejection::DeadlineExceeded
                } else if ops
                    .read_limit_exceeded
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    Rejection::ReadLimitExceeded
                } else {
                    Rejection::ExecutionFailed
                }
            })?;
            if plan.snapshot_versions != [binding.delta_version]
                || plan.run_tasks != 1
                || plan.scans.len() != 1
                || plan.scans[0].leaf_tasks != 1
                || plan.scans[0].native_tasks != 0
            {
                return Err(Rejection::SnapshotMismatch);
            }
            let mut result = json!({
                "snapshot": snapshot,
                "planning_read_bytes": ops.snapshot().bytes_read,
                "reserved_table_read_bytes": self.bytes,
                "planned_leaf_tasks": plan.scans[0].leaf_tasks,
                "planned_reducer_tasks": plan.run_tasks,
            });
            if let Some(executor) = &self.executor {
                let output = CountStoreClient::new_expecting(
                    ScopedTransport {
                        config: self.clone(),
                        bound,
                        execution_nonce: Some(nonce),
                    },
                    &self.scope,
                )
                .map_err(|_| Rejection::ScopeMismatch)?;
                let ctx = super::RunContext {
                    table_store: store,
                    output: Arc::new(output),
                    authorized: self.root.clone(),
                    executor: executor.clone(),
                    leaf_endpoints: Vec::new(),
                    max_concurrency: 1,
                    task_concurrency: 1,
                    native_max_buffered_bytes: 16 << 20,
                    scratch_root: None,
                };
                // The driver shares the front door actor's non-Send run future.
                let error = tokio::task::spawn_blocking(move || {
                    runtime.block_on(axon_front_door::run::run(
                        &ctx,
                        planned,
                        axon_dist_harness::RunControl::default(),
                        deadline_at_ms,
                        0,
                    ))
                })
                .await
                .map_err(|_| Rejection::OutcomeUnknown)?
                .err()
                .ok_or(Rejection::OutcomeUnknown)?;
                if ops
                    .read_limit_exceeded
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    return Err(Rejection::ReadLimitExceeded);
                }
                result["planning_read_bytes"] = json!(ops.snapshot().bytes_read);
                result["execution_refusal"] = json!(error.to_string());
            }
            Ok(result)
        }
        .await;

        // Even if both finish replies are lost, release can prove closure from the durable
        // row. A pending row, foreign marker, STOP or ambiguous write still refuses release.
        let _ = self.reconcile("capture_finish", &identity).await;
        self.reconcile("capture_release", &identity).await?;
        let status = Rejection::QualificationCaptureSettled;
        Ok((
            status.into_response().status(),
            [(super::header::CACHE_CONTROL, "no-store")],
            Json(json!({"error": status, "capture": result?})),
        )
            .into_response())
    }

    async fn reconcile(
        &self,
        op: &str,
        identity: &serde_json::Value,
    ) -> std::result::Result<(), Rejection> {
        for _ in 0..2 {
            if matches!(
                tokio::time::timeout(
                    super::Duration::from_secs(1),
                    self.capture_phase(op, identity)
                )
                .await,
                Ok(Ok(true))
            ) {
                return Ok(());
            }
        }
        Err(Rejection::OutcomeUnknown)
    }

    async fn capture_phase(
        &self,
        op: &str,
        args: &serde_json::Value,
    ) -> std::result::Result<bool, Rejection> {
        let body = serde_json::to_vec(&json!({"op": op, "args": args}))
            .map_err(|_| Rejection::ExecutionFailed)?;
        let reply = self
            .post(body, 4096)
            .await
            .map_err(|_| Rejection::OutcomeUnknown)?;
        let reply: serde_json::Value =
            serde_json::from_slice(&reply).map_err(|_| Rejection::OutcomeUnknown)?;
        if reply == json!({"status": "ok", "phase": op, "identity": args}) {
            Ok(true)
        } else if op == "capture_begin"
            && reply == json!({"status": "refused", "phase": op, "identity": args})
        {
            Ok(false)
        } else {
            Err(Rejection::OutcomeUnknown)
        }
    }

    async fn reserve(
        &self,
        profile_sha: &str,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<ScopeBinding, Rejection> {
        let bound = tokio::time::timeout_at(deadline, self.preflight())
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
                Ok(bound)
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

    async fn preflight(&self) -> std::result::Result<ScopeBinding, Rejection> {
        let reply = self
            .post(BINDING_REQUEST.to_vec(), 4096)
            .await
            .map_err(|_| Rejection::ScopedAdmissionRefused)?;
        let bound =
            ScopeBinding::from_wire(&reply).map_err(|_| Rejection::ScopedAdmissionRefused)?;
        let transport = ScopedTransport {
            config: self.clone(),
            bound: bound.clone(),
            execution_nonce: None,
        };
        let store = CountStoreClient::new_expecting(transport, &self.scope)
            .map_err(|_| Rejection::ScopeMismatch)?;
        match axon_object_commit::read_stop(&store, &self.root).await {
            Ok(Some(_)) => Err(Rejection::Stopped),
            Ok(None) => Ok(bound),
            Err(_) => Err(Rejection::ScopedAdmissionRefused),
        }
    }

    async fn post(&self, body: Vec<u8>, limit: usize) -> std::result::Result<Vec<u8>, CallError> {
        self.post_scoped(body, limit, None).await
    }

    async fn post_scoped(
        &self,
        body: Vec<u8>,
        limit: usize,
        nonce: Option<&str>,
    ) -> std::result::Result<Vec<u8>, CallError> {
        let lost = |error: reqwest::Error| CallError::Lost(error.to_string());
        let mut request = self
            .client
            .post(self.endpoint.url())
            .header("content-type", "application/json")
            .header("x-axon-count-root", self.scope.root())
            .header("x-axon-count-execution", self.scope.execution_id())
            .header("x-axon-count-owner", &self.owner)
            .body(body);
        if self.capture_enabled() {
            request = request
                .header("x-axon-count-capture", "1")
                .header("x-axon-count-capture-manifest", &self.manifest_sha256);
        }
        if let Some(owner) = &self.marker_owner {
            request = request
                .header("x-axon-count-marker-owner", owner)
                .header("x-axon-count-output-root", self.root.url())
                .header("x-axon-count-control", &self.control_bucket);
        }
        if let Some(nonce) = nonce {
            request = request
                .header("x-axon-count-execution-nonce", nonce)
                .timeout(super::Duration::from_secs(2));
        }
        let mut response = request.send().await.map_err(lost)?;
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

struct ScopedTransport {
    config: ScopedAdmission,
    bound: ScopeBinding,
    execution_nonce: Option<String>,
}

impl ScopedTransport {
    fn allows(&self, request: &CountRequest) -> bool {
        if self.bound.role() != CountRole::Coordinator {
            return false;
        }
        if matches!(request, CountRequest::Get { key } if key == STOP_RELATIVE_KEY) {
            return true;
        }
        let Some(owner) = &self.config.marker_owner else {
            return false;
        };
        let id = self.bound.execution_id();
        if self.execution_nonce.is_some() {
            let control = format!("x/{id}/_control/{id}");
            return match request {
                CountRequest::Get { key } | CountRequest::Cas { key, .. } => {
                    key == &format!("{control}/_execution.json")
                }
                CountRequest::Create { key, .. } => {
                    key == &format!("{control}/_execution.json")
                        || key == &format!("{control}/partial/_stage.json")
                }
                _ => false,
            };
        }
        let legacy = format!("_ops/running/{id}");
        let marker = format!("{legacy}~{owner}");
        let slot = format!("_ops/owners/{id}");
        match request {
            CountRequest::Get { key } => key == &legacy || key == &marker || key == &slot,
            CountRequest::Create { key, .. } => key == &slot || key == &marker,
            CountRequest::Cas { key, .. } => key == &slot,
            CountRequest::Remove { key } => key == &marker,
            CountRequest::Head { .. } | CountRequest::List { .. } => false,
        }
    }
}

type ScopedCall<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = std::result::Result<CountReply, CallError>> + Send + 'a>,
>;

impl CountStoreTransport for ScopedTransport {
    fn binding(&self) -> &ScopeBinding {
        &self.bound
    }

    fn call<'a>(&'a self, request: &'a CountRequest) -> ScopedCall<'a> {
        Box::pin(async move {
            if !self.allows(request) {
                return Err(CallError::NotSent(
                    "outside the scoped coordinator transport".into(),
                ));
            }
            let bytes = self
                .config
                .post_scoped(
                    request.to_wire(),
                    MAX_REPLY_BYTES,
                    self.execution_nonce.as_deref(),
                )
                .await?;
            CountReply::from_wire(request.op(), &bytes)
                .map_err(|error| CallError::BadReply(error.to_string()))
        })
    }
}
