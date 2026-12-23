//! Loopback-only transports for native receiver qualification.
use super::{
    capture_count, count_plan, count_query, json, now_ms, reservation_receipt, sha256_hex, Arc,
    Catalog, CountingObjectStore, Entry, HostedCount, InMemory, Ingress, IntoResponse, Json,
    OutputRootV3, PlanDefaults, Profile, Rejection, Response, Result, StatusCode, TableOps,
};
use axon_object_commit::count_store::{
    CallError, CountReply, CountRequest, CountRole, CountStoreClient, CountStoreTransport,
    LoopbackEndpoint, ScopeBinding, BINDING_REQUEST, MAX_REPLY_BYTES, STOP_RELATIVE_KEY,
};

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const EXCHANGE_CAP: u64 = 65_536;
const OUTPUT_CAP: u64 = 4096;
const CONTROL_PLANNING_CAP: u64 = 16_384;
const CONTROL_LEAF_CAP: u64 = 16_932;
const CONTROL_ROOT: &str = "r2://exchange/count-control-qualification/";
const CONTROL_OWNER: &str = "local-count-control-owner";
const CONTROL_MANIFEST: &str = "1cb406ecc6ad702d4e95bcdc713c4b863dd3368ff54875caed45e7c699f2d646";
const STAGE_REFUSAL: &str = "durable_authority_required";

#[derive(serde::Deserialize)]
#[serde(tag = "disposition", rename_all = "snake_case", deny_unknown_fields)]
enum ControlAdmission {
    Admitted {
        ok: bool,
        admitted: bool,
        epoch: u64,
        generation: u64,
    },
    Tracked {
        ok: bool,
        admitted: bool,
        granted: bool,
    },
}

fn control_grant(reply: &[u8]) -> std::result::Result<(), Rejection> {
    match serde_json::from_slice(reply) {
        Ok(ControlAdmission::Admitted {
            ok: true,
            admitted: true,
            epoch: 1,
            generation: 1,
        }) => Ok(()),
        Ok(ControlAdmission::Tracked {
            ok: true,
            admitted: false,
            granted: _granted,
        }) => Err(Rejection::ExecutionUsed),
        _ => match serde_json::from_slice::<serde_json::Value>(reply) {
            Ok(value) if value == json!({"ok": false, "admitted": false, "error": "deadline"}) => {
                Err(Rejection::DeadlineExceeded)
            }
            Ok(value) if value == json!({"ok": false, "admitted": false, "error": "stopped"}) => {
                Err(Rejection::Stopped)
            }
            Ok(value)
                if [
                    "count_control_disabled",
                    "admission_disabled",
                    "invalid_request",
                    "invalid_budget",
                    "scope_mismatch",
                    "execution_mismatch",
                    "owner_mismatch",
                    "key_mismatch",
                    "identity_conflict",
                    "stale_generation",
                ]
                .iter()
                .any(|error| value == json!({"ok": false, "admitted": false, "error": error})) =>
            {
                Err(Rejection::ScopedAdmissionRefused)
            }
            _ => Err(Rejection::OutcomeUnknown),
        },
    }
}

#[derive(Clone)]
pub(super) struct ScopedAdmission {
    pub(super) bytes: u64,
    planning_cap: u64,
    capture_prefix: Option<String>,
    control_prefix: Option<String>,
    budget_dispatch: Option<Arc<axon_leaf_client::LeafClient>>,
    manifest_sha256: String,
    endpoint: LoopbackEndpoint,
    scope: ScopeBinding,
    root: OutputRootV3,
    owner: String,
    marker_owner: Option<String>,
    control_bucket: String,
    client: reqwest::Client,
    executor: Option<axon_dist_harness::Executor>,
    dispatch_secret: Option<String>,
    exchange: bool,
    writer: Option<(String, String)>,
}

impl ScopedAdmission {
    pub(super) fn configure(
        profile: &Profile,
        hosted: &HostedCount,
        entries: &[Entry],
        endpoint: &str,
        marker_owner: Option<String>,
        capture: bool,
        control: bool,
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
        if control
            && (hosted.planning_read_bytes != CONTROL_PLANNING_CAP
                || bytes != CONTROL_PLANNING_CAP + CONTROL_LEAF_CAP
                || hosted.output_root != CONTROL_ROOT
                || profile.binding.execution_id != "a".repeat(64)
                || profile.binding.enforcement_owner != CONTROL_OWNER
                || profile.binding.delta_version != 0
                || profile.binding.manifest_sha256 != CONTROL_MANIFEST)
        {
            return Err("COUNT CONTROL qualification requires the pinned v0 fixture".into());
        }
        Ok(Self {
            bytes,
            capture_prefix: capture.then(|| prefix.clone()),
            control_prefix: control.then_some(prefix),
            budget_dispatch: None,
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
            dispatch_secret: None,
            exchange: false,
            writer: None,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
        })
    }

    pub(super) fn with_budget_dispatch(
        mut self,
        deployment: axon_front_door::deploy::Lookup<'_>,
        profile_sha: &str,
    ) -> Result<Self> {
        let key = deployment("COUNT_DISPATCH_HMAC_KEY").ok_or("missing COUNT dispatch key")?;
        let secret = deployment("LEAF_SHARED_SECRET").ok_or("missing task secret")?;
        self.budget_dispatch = Some(Arc::new(axon_leaf_client::LeafClient::count(
            format!("http://{}", self.endpoint.addr()),
            secret,
            CONTROL_LEAF_CAP,
            &key,
            self.owner.clone(),
            profile_sha,
        )?));
        Ok(self)
    }

    pub(super) fn with_execution(
        mut self,
        deployment: axon_front_door::deploy::Lookup<'_>,
        profile_sha: &str,
        mode: &str,
    ) -> Result<Self> {
        if self.control_enabled() && self.budget_dispatch.is_some() {
            self.capture_prefix.clone_from(&self.control_prefix);
        }
        if !self.capture_enabled() {
            return Err("scoped COUNT execution probe requires capture".into());
        }
        let origin = format!("http://{}", self.endpoint.addr());
        let leaf_bytes = self
            .bytes
            .checked_sub(self.planning_cap)
            .filter(|bytes| *bytes != 0)
            .ok_or("invalid scoped COUNT leaf allowance")?;
        let secret = deployment("LEAF_SHARED_SECRET").ok_or("missing task secret")?;
        let dispatch_key =
            deployment("COUNT_DISPATCH_HMAC_KEY").ok_or("missing COUNT dispatch key")?;
        let mut leaf_pool = axon_leaf_client::LeafClient::count(
            format!("{origin}/probe-leaf"),
            secret.clone(),
            leaf_bytes,
            &dispatch_key,
            self.owner.clone(),
            profile_sha,
        )?;
        if self.control_enabled() {
            let admission = self.clone();
            let profile = profile_sha.to_owned();
            leaf_pool.bind_before_count(Box::new(move |task, bytes| {
                let bind = admission.dispatch_binding(
                    &profile,
                    task.deadline_at_ms,
                    &task.identity,
                    bytes,
                );
                let admission = admission.clone();
                let remaining = task.deadline_at_ms.saturating_sub(now_ms());
                Box::pin(async move {
                    let deadline =
                        tokio::time::Instant::now() + super::Duration::from_millis(remaining);
                    admission.bind_dispatch(bind, deadline).await.is_ok()
                })
            }));
        }
        self.exchange = mode == "exchange";
        if self.exchange && (self.bytes != 33_316 || self.planning_cap != 16_384) {
            return Err("unexpected COUNT exchange fixture reservation".into());
        }
        if mode != "1" {
            self.dispatch_secret = Some(secret.clone());
        }
        let mut native_pool =
            axon_leaf_client::LeafClient::new(vec![format!("{origin}/probe-native")], secret, 1)?;
        native_pool.max_retries = 0;
        self.executor = Some(axon_dist_harness::Executor::Http {
            leaf_pool: Arc::new(leaf_pool),
            native_pool: Some(Arc::new(native_pool)),
        });
        Ok(self)
    }

    pub(super) fn exchange_enabled(&self) -> bool {
        self.exchange
    }

    pub(super) fn with_writer(mut self, token: String, boot_id: String) -> Result<Self> {
        if !axon_object_commit::synthetic::digest(&token) {
            return Err("invalid COUNT qualification writer token".into());
        }
        self.writer = Some((token, boot_id));
        Ok(self)
    }

    pub(super) fn control_enabled(&self) -> bool {
        self.control_prefix.is_some()
    }

    pub(super) async fn qualify_control(
        &self,
        ingress: &Ingress,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Response, Rejection> {
        let prefix = self
            .control_prefix
            .as_deref()
            .ok_or(Rejection::ScopedAdmissionRefused)?;
        self.admit_control(ingress, deadline_at_ms, deadline)
            .await?;
        let execution = self.scope.execution_id();
        let profile = &ingress.profile;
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
        let planned = async {
            capture_count(
                profile,
                &ingress.manifest,
                deadline_at_ms,
                &memory,
                &ops,
                frozen,
                self.planning_cap,
            )
            .await?;
            let store: Arc<dyn object_store::ObjectStore> = memory;
            let binding = &profile.binding;
            let catalog = Catalog::parse(&format!("orders={}", binding.table_uri))
                .map_err(|_| Rejection::ScopeMismatch)?;
            let root = axon_front_door::run::execution_root(&self.root, execution)
                .map_err(|_| Rejection::ScopeMismatch)?;
            let execution = execution.to_owned();
            let runtime = tokio::runtime::Handle::current();
            tokio::task::spawn_blocking(move || runtime.block_on(async move {
                let (planned, shape) = axon_front_door::plan::plan(
                    &count_query(0), &execution, &catalog, &store, &root.url(),
                    &PlanDefaults::default(), deadline_at_ms.saturating_sub(now_ms()),
                ).await.map_err(|_| Rejection::ExecutionFailed)?;
                if shape.snapshot_versions != [0] || shape.run_tasks != 1 ||
                    !matches!(shape.scans.as_slice(), [scan] if scan.leaf_tasks == 1 && scan.native_tasks == 0)
                {
                    return Err(Rejection::SnapshotMismatch);
                }
                let axon_front_door::plan::Planned::Aggregate { uri, request, mut spec } = planned else {
                    return Err(Rejection::ExecutionFailed);
                };
                spec.partial_limits.max_bytes = EXCHANGE_CAP;
                spec.partial_limits.max_parts = 1;
                let engine = delta_kernel_default_engine::DefaultEngineBuilder::new(store.clone()).build();
                let plan = axon_scan_coordinator::ScanCoordinator::new(&uri, Arc::new(engine), store)
                    .plan_reduce(request, spec).await.map_err(|_| Rejection::ExecutionFailed)?;
                if plan.partial.len() != 1 || plan.empty.is_some() {
                    return Err(Rejection::SnapshotMismatch);
                }
                let task = plan.partial_envelope(0, 1, "f1-i1", deadline_at_ms)
                    .map_err(|_| Rejection::ExecutionFailed)?;
                let body = serde_json::to_vec(&task).map_err(|_| Rejection::ExecutionFailed)?;
                Ok((task.identity, body))
            })).await.map_err(|_| Rejection::ExecutionFailed)?
        };
        let (identity, task) = tokio::time::timeout_at(deadline, planned)
            .await
            .map_err(|_| Rejection::DeadlineExceeded)??;
        let route = if self.budget_dispatch.is_some() {
            let bind =
                self.dispatch_binding(&ingress.profile_sha, deadline_at_ms, &identity, &task);
            self.bind_dispatch(bind, deadline).await?;
            "dispatch"
        } else {
            "leaf"
        };
        let reply = self
            .control_call(route, task, deadline, Some(ops.snapshot().bytes_read))
            .await?;
        match reply.as_slice() {
            b"observed" => Err(Rejection::QualificationAdmissionSettled),
            b"stopped" => Err(Rejection::Stopped),
            _ => Err(Rejection::OutcomeUnknown),
        }
    }

    async fn admit_control(
        &self,
        ingress: &Ingress,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), Rejection> {
        let execution = self.scope.execution_id();
        let key_root = self.root.object_prefix();
        let mut admit = json!({
            "scope": self.root.url(), "execution_id": execution, "owner": CONTROL_OWNER,
            "epoch": 1, "generation": 1,
            "slot_key": format!("{key_root}_ops/owners/{execution}"),
            "marker_key": format!("{key_root}_ops/running/{execution}~{CONTROL_OWNER}"),
        });
        if self.budget_dispatch.is_some() {
            admit["budget"] = json!({
                "profile_sha256": ingress.profile_sha, "owner_sha256": self.owner,
                "deadline_at_ms": deadline_at_ms, "reserved_table_read_bytes": self.bytes,
                "planning_read_bytes": self.planning_cap, "leaf_read_bytes": CONTROL_LEAF_CAP,
            });
        }
        // The receiver has already checked the combined cap. A fresh authority binds on admit.
        let reply = self
            .control_call("admit", admit.to_string().into_bytes(), deadline, None)
            .await?;
        control_grant(&reply)?;
        if now_ms() >= deadline_at_ms || tokio::time::Instant::now() >= deadline {
            return Err(Rejection::DeadlineExceeded);
        }

        Ok(())
    }

    fn dispatch_binding(
        &self,
        profile_sha: &str,
        deadline_at_ms: u64,
        identity: &axon_scan_task::v3::TaskIdentityV3,
        task: &[u8],
    ) -> serde_json::Value {
        json!({
            "scope": self.root.url(), "epoch": 1, "generation": 1,
            "owner_sha256": self.owner, "profile_sha256": profile_sha,
            "deadline_at_ms": deadline_at_ms, "leaf_read_bytes": CONTROL_LEAF_CAP,
            "task_sha256": sha256_hex(task), "task_bytes": task.len(), "identity": identity,
        })
    }

    async fn bind_dispatch(
        &self,
        bind: serde_json::Value,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), Rejection> {
        let reply = self
            .control_call("bind", bind.to_string().into_bytes(), deadline, None)
            .await?;
        match serde_json::from_slice::<serde_json::Value>(&reply) {
            Ok(value) if value == json!({"ok":true,"bound":true}) => {}
            Ok(value) if value == json!({"ok":false,"error":"stopped"}) => {
                return Err(Rejection::Stopped);
            }
            Ok(value) if value == json!({"ok":false,"error":"deadline"}) => {
                return Err(Rejection::DeadlineExceeded);
            }
            _ => return Err(Rejection::OutcomeUnknown),
        }
        Ok(())
    }

    async fn control_call(
        &self,
        route: &str,
        body: Vec<u8>,
        deadline: tokio::time::Instant,
        planning_bytes: Option<u64>,
    ) -> std::result::Result<Vec<u8>, Rejection> {
        if tokio::time::Instant::now() >= deadline {
            return Err(Rejection::DeadlineExceeded);
        }
        tokio::time::timeout_at(deadline, async {
            let mut request = self
                .client
                .post(format!(
                    "http://{}/v1/control-qualification/{route}",
                    self.endpoint.addr()
                ))
                .header("content-type", "application/json")
                .body(body);
            if let Some(bytes) = planning_bytes {
                request = request.header("x-axon-qualification-planning-bytes", bytes.to_string());
            }
            if route == "dispatch" {
                request = request
                    .header("x-axon-count-epoch", "1")
                    .header("x-axon-count-generation", "1");
            }
            let mut request = request.build().map_err(|_| Rejection::OutcomeUnknown)?;
            if route == "dispatch" {
                self.budget_dispatch
                    .as_ref()
                    .ok_or(Rejection::ScopedAdmissionRefused)?
                    .sign_count_request(&mut request)
                    .map_err(|_| Rejection::ScopedAdmissionRefused)?;
            }
            let reply = self
                .client
                .execute(request)
                .await
                .map_err(|_| Rejection::OutcomeUnknown)?;
            read_reply(reply, 1024)
                .await
                .map_err(|_| Rejection::OutcomeUnknown)
        })
        .await
        .map_err(|_| Rejection::OutcomeUnknown)?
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
                probe: None,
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

    async fn begin_legacy_capture(
        &self,
        ingress: &Ingress,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
        identity: &serde_json::Value,
    ) -> std::result::Result<ScopeBinding, Rejection> {
        let owner = self
            .marker_owner
            .as_deref()
            .ok_or(Rejection::ScopedAdmissionRefused)?;
        if self.exchange {
            let body = serde_json::to_vec(&json!({"op": "capture_lane", "args": {}}))
                .map_err(|_| Rejection::ExecutionFailed)?;
            let reply = tokio::time::timeout_at(deadline, self.post(body, 128))
                .await
                .map_err(|_| Rejection::OutcomeUnknown)?
                .map_err(|_| Rejection::OutcomeUnknown)?;
            match serde_json::from_slice::<serde_json::Value>(&reply).ok() {
                Some(value) if value == json!({"status": "ready"}) => {}
                Some(value) if value == json!({"status": "used"}) => {
                    return Err(Rejection::ExecutionUsed)
                }
                Some(value) if self.writer.is_some() && value == json!({"status": "stopped"}) => {
                    return Err(Rejection::Stopped)
                }
                _ => return Err(Rejection::OutcomeUnknown),
            }
        }
        let bound = self
            .reserve(&ingress.profile_sha, deadline_at_ms, deadline)
            .await?;
        let store = CountStoreClient::new_expecting(
            ScopedTransport {
                config: self.clone(),
                bound: bound.clone(),
                probe: None,
            },
            &self.scope,
        )
        .map_err(|_| Rejection::ScopeMismatch)?;
        tokio::time::timeout_at(deadline, self.mark(&store, owner))
            .await
            .map_err(|_| Rejection::OutcomeUnknown)??;
        if tokio::time::Instant::now() >= deadline || now_ms() >= deadline_at_ms {
            self.reconcile("capture_abandon", identity).await?;
            self.reconcile("capture_release", identity).await?;
            return Err(Rejection::DeadlineExceeded);
        }
        let begun =
            match tokio::time::timeout_at(deadline, self.capture_phase("capture_begin", identity))
                .await
            {
                Ok(Ok(begun)) => begun,
                _ => {
                    // Reconciliation may observe a durable refusal. An absent or pending row
                    // cannot authorize release after an ambiguous begin.
                    self.reconcile("capture_release", identity).await?;
                    return Err(Rejection::ScopedAdmissionRefused);
                }
            };
        if !begun {
            self.reconcile("capture_release", identity).await?;
            return Err(Rejection::ScopedAdmissionRefused);
        }

        Ok(bound)
    }

    pub(super) async fn capture(
        &self,
        ingress: &Ingress,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
        ipc_cap: u64,
        preview_cap: u64,
    ) -> std::result::Result<Response, Rejection> {
        let profile = &ingress.profile;
        let binding = &profile.binding;
        let prefix = self
            .capture_prefix
            .as_deref()
            .ok_or(Rejection::ScopedAdmissionRefused)?;
        let nonce = super::Uuid::new_v4().simple().to_string();
        let identity = json!({
            "nonce": nonce,
            "manifest_sha256": binding.manifest_sha256,
            "deadline_at_ms": deadline_at_ms,
            "receipt_sha256": sha256_hex(&reservation_receipt(
                &ingress.profile_sha, deadline_at_ms, self.bytes, self.planning_cap,
            )?),
        });
        let bound = if self.control_enabled() {
            self.admit_control(ingress, deadline_at_ms, deadline)
                .await?;
            if !tokio::time::timeout_at(deadline, self.capture_phase("capture_begin", &identity))
                .await
                .map_err(|_| Rejection::OutcomeUnknown)??
            {
                return Err(Rejection::OutcomeUnknown);
            }
            self.scope.clone()
        } else {
            self.begin_legacy_capture(ingress, deadline_at_ms, deadline, &identity)
                .await?
        };

        // The request can time out while this actor owns the grant. Join every read and planning
        // future before closing it, so a dropped HTTP future cannot release active work.
        let mut completed = None;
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
            let probe = self
                .executor
                .as_ref()
                .map(|_| ExecutionProbe::new(&root, &self.scope, &nonce).map(Arc::new))
                .transpose()?;
            let execution = binding.execution_id.clone();
            let query = count_query(binding.delta_version);
            let runtime = tokio::runtime::Handle::current();
            // The planner's future has the same Send limitation as in the front door.
            let planning_store = store.clone();
            let planner_runtime = runtime.clone();
            let (mut planned, plan) = tokio::task::spawn_blocking(move || {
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
            if self.dispatch_secret.is_some() {
                let axon_front_door::plan::Planned::Aggregate { spec, .. } = &mut planned else {
                    return Err(Rejection::ExecutionFailed);
                };
                spec.partial_limits.max_bytes = EXCHANGE_CAP;
                spec.final_limits.max_bytes = OUTPUT_CAP;
                if self.exchange {
                    spec.partial_limits.max_parts = 1;
                    spec.final_limits.max_parts = 1;
                    spec.reducer = Some(axon_scan_task::v3::FinalAggregateLimitsV3 {
                        max_groups: 1,
                        max_distinct_values: 1,
                        max_part_bytes: EXCHANGE_CAP,
                        max_buffered_bytes: 16 << 20,
                    });
                }
            }
            let mut result = json!({
                "snapshot": snapshot,
                "planning_read_bytes": ops.snapshot().bytes_read,
                "reserved_table_read_bytes": self.bytes,
                "planned_leaf_tasks": plan.scans[0].leaf_tasks,
                "planned_reducer_tasks": plan.run_tasks,
            });
            if let (Some(executor), Some(probe)) = (&self.executor, probe) {
                let output = CountStoreClient::new_expecting(
                    ScopedTransport {
                        config: self.clone(),
                        bound,
                        probe: Some(probe.clone()),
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
                let output = ctx.output.clone();
                let mut ctx = ctx;
                ctx.leaf_endpoints = vec![format!("http://{}/probe-leaf", self.endpoint.addr())];
                // The driver shares the front door actor's non-Send run future.
                let outcome = tokio::task::spawn_blocking(move || {
                    runtime.block_on(axon_front_door::run::run(
                        &ctx,
                        planned,
                        axon_dist_harness::RunControl::default(),
                        deadline_at_ms,
                        0,
                    ))
                })
                .await
                .map_err(|_| Rejection::OutcomeUnknown)?;
                if ops
                    .read_limit_exceeded
                    .load(std::sync::atomic::Ordering::Relaxed)
                {
                    return Err(Rejection::ReadLimitExceeded);
                }
                result["planning_read_bytes"] = json!(ops.snapshot().bytes_read);
                if self.exchange {
                    let (super::ManifestRefV1::Reduce(seal), metrics) =
                        outcome.map_err(|error| {
                            eprintln!("local COUNT exchange: {error}");
                            Rejection::OutcomeUnknown
                        })?
                    else {
                        return Err(Rejection::OutcomeUnknown);
                    };
                    let (batch, _, totals) = axon_dist_harness::read_reduce_bounded(
                        output.as_ref(),
                        &seal,
                        &self.root,
                        OUTPUT_CAP,
                    )
                    .await
                    .map_err(|error| {
                        eprintln!("local COUNT readback: {error}");
                        Rejection::OutcomeUnknown
                    })?;
                    if metrics.leaf_invocations != 1
                        || metrics.native_invocations != 1
                        || totals.parts != 1
                        || totals.rows != 1
                        || totals.bytes != metrics.result_bytes
                    {
                        return Err(Rejection::OutcomeUnknown);
                    }
                    completed = Some(super::CountResult {
                        batch,
                        scan_bytes: self.bytes,
                        leaf_invocations: metrics.leaf_invocations,
                        native_invocations: metrics.native_invocations,
                        files: result["snapshot"]["file_count"]
                            .as_u64()
                            .ok_or(Rejection::OutcomeUnknown)?,
                    });
                    return Ok(result);
                }
                // The dispatch profile owns the attempt only through the leaf read claim.
                // Without an exchange commit and terminal fence, retain the running owner.
                if self.dispatch_secret.is_some() || !probe.confirmed(outcome.map(|_| ())) {
                    return Err(Rejection::OutcomeUnknown);
                }
                self.reconcile("capture_prove", &identity).await?;
                result["execution_refusal"] = json!({
                    "key": format!("{}{}", self.scope.root(), probe.stage),
                    "reason": STAGE_REFUSAL,
                });
            }
            Ok(result)
        }
        .await;

        // Even if both finish replies are lost, release can prove closure from the durable
        // row. A pending row, foreign marker, STOP or ambiguous write still refuses release.
        if self.executor.is_some() && result.is_err() {
            return Err(Rejection::OutcomeUnknown);
        }
        if self.control_enabled() {
            let count = completed.ok_or(Rejection::OutcomeUnknown)?;
            let mut evidence = identity;
            evidence["planning_read_bytes"] = result?["planning_read_bytes"].clone();
            if !tokio::time::timeout_at(
                deadline,
                self.capture_phase("publication_verified", &evidence),
            )
            .await
            .map_err(|_| Rejection::OutcomeUnknown)??
            {
                return Err(Rejection::OutcomeUnknown);
            }
            return super::count_response(profile, count, deadline_at_ms, ipc_cap, preview_cap);
        }
        let _ = self.reconcile("capture_finish", &identity).await;
        self.reconcile("capture_release", &identity).await?;
        if let Some(result) = completed {
            return super::count_response(profile, result, deadline_at_ms, ipc_cap, preview_cap);
        }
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
            probe: None,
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
        if let Some((token, boot_id)) = &self.writer {
            request = request
                .header("x-axon-count-writer-token", token)
                .header("x-axon-count-writer-boot", boot_id);
        }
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
            if let Some(secret) = &self.dispatch_secret {
                request = request.header("x-leaf-shared-secret", secret);
            }
        }
        read_reply(request.send().await.map_err(lost)?, limit).await
    }
}

async fn read_reply(
    mut response: reqwest::Response,
    limit: usize,
) -> std::result::Result<Vec<u8>, CallError> {
    let lost = |error: reqwest::Error| CallError::Lost(error.to_string());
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

struct ScopedTransport {
    config: ScopedAdmission,
    bound: ScopeBinding,
    probe: Option<Arc<ExecutionProbe>>,
}

impl ScopedTransport {
    fn allows(&self, request: &CountRequest) -> bool {
        if self.bound.role() != CountRole::Coordinator {
            return false;
        }
        if matches!(request, CountRequest::Get { key } if key == STOP_RELATIVE_KEY) {
            return true;
        }
        let id = self.bound.execution_id();
        if let Some(probe) = &self.probe {
            if self.config.dispatch_secret.is_some() {
                let base = probe
                    .record
                    .strip_suffix("_execution.json")
                    .unwrap_or_default();
                let stage_key = |key: &str| {
                    key.strip_prefix(base).is_some_and(|relative| {
                        matches!(relative, "partial/_stage.json" | "final/_stage.json")
                    })
                };
                let fence_key = |key: &str| {
                    key.strip_prefix(base).is_some_and(|relative| {
                        matches!(
                            relative.split('/').collect::<Vec<_>>().as_slice(),
                            ["partial" | "final", _, "_fence.json"]
                        )
                    })
                };
                let seal_key = |key: &str| {
                    key.strip_prefix(base).is_some_and(|suffix| {
                        matches!(suffix, "partial/_seal.json" | "final/_seal.json")
                    })
                };
                let part_key = |key: &str| {
                    let data = format!("x/{id}/{id}/");
                    key.strip_prefix(&data).is_some_and(|suffix| {
                        matches!(
                            suffix.split('/').collect::<Vec<_>>().as_slice(),
                            [
                                "partial" | "final",
                                _,
                                "00000000000000000001",
                                "f1-i1",
                                "_receipt.json" | "_manifest" | "0000000000",
                                ..
                            ]
                        )
                    })
                };
                return match request {
                    CountRequest::Get { key } if self.config.exchange => {
                        key == &probe.record
                            || fence_key(key)
                            || stage_key(key)
                            || seal_key(key)
                            || part_key(key)
                    }
                    CountRequest::Create { key, .. } if self.config.exchange && seal_key(key) => {
                        true
                    }
                    CountRequest::Get { key } | CountRequest::Cas { key, .. } => {
                        key == &probe.record || fence_key(key)
                    }
                    CountRequest::Create { key, .. } => {
                        key == &probe.record || stage_key(key) || fence_key(key)
                    }
                    _ => false,
                };
            }
            return match request {
                CountRequest::Get { key } | CountRequest::Cas { key, .. } => key == &probe.record,
                CountRequest::Create { key, .. } => key == &probe.record || key == &probe.stage,
                _ => false,
            };
        }
        let Some(owner) = &self.config.marker_owner else {
            return false;
        };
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
            let result = async {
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
                        self.probe.as_ref().map(|probe| probe.nonce.as_str()),
                    )
                    .await?;
                CountReply::from_wire(request.op(), &bytes)
                    .map_err(|error| CallError::BadReply(error.to_string()))
            }
            .await;
            if let Some(probe) = &self.probe {
                probe.observe(request, &result);
            }
            result
        })
    }
}

struct ExecutionProbe {
    nonce: String,
    record: String,
    stage: String,
    refusals: AtomicUsize,
    invalid: AtomicBool,
}

impl ExecutionProbe {
    fn new(
        root: &OutputRootV3,
        scope: &ScopeBinding,
        nonce: &str,
    ) -> std::result::Result<Self, Rejection> {
        let relative = |key: String| {
            key.strip_prefix(scope.root())
                .map(str::to_owned)
                .ok_or(Rejection::ScopeMismatch)
        };
        let id = scope.execution_id();
        let record = root
            .execution_record(id)
            .map_err(|_| Rejection::ScopeMismatch)?;
        let stage = root
            .stage_plan(id, "partial")
            .map_err(|_| Rejection::ScopeMismatch)?;
        Ok(Self {
            nonce: nonce.to_owned(),
            record: relative(record.object_key)?,
            stage: relative(stage.object_key)?,
            refusals: AtomicUsize::new(0),
            invalid: AtomicBool::new(false),
        })
    }

    fn observe(&self, request: &CountRequest, reply: &std::result::Result<CountReply, CallError>) {
        let strong_etag = |etag: &str| {
            etag.len() == 32 && etag.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        };
        match (request, reply) {
            (CountRequest::Create { key, .. }, Ok(CountReply::Rejected { reason, size: None }))
                if key == &self.stage && reason == STAGE_REFUSAL =>
            {
                self.refusals.fetch_add(1, Ordering::Relaxed);
            }
            (
                CountRequest::Create { key, body },
                Ok(CountReply::Created {
                    size,
                    etag: Some(etag),
                }),
            ) if key == &self.record && *size == body.len() as u64 && strong_etag(etag) => {}
            (
                CountRequest::Get { key },
                Ok(CountReply::Object {
                    size,
                    body: Some(body),
                    etag: Some(etag),
                }),
            ) if key == &self.record && *size == body.len() as u64 && strong_etag(etag) => {}
            (
                CountRequest::Cas { key, body, .. },
                Ok(CountReply::Swapped {
                    size,
                    etag: Some(etag),
                }),
            ) if key == &self.record && *size == body.len() as u64 && strong_etag(etag) => {}
            (CountRequest::Cas { key, body, .. }, Ok(CountReply::Unknown))
                if key == &self.record
                    && serde_json::from_slice::<axon_scan_task::v3::ExecutionRecordV3>(body)
                        .is_ok_and(|doc| {
                            matches!(
                                doc.state,
                                axon_scan_task::v3::ExecutionStateV3::Cancelled {
                                    fenced: true,
                                    ..
                                }
                            )
                        }) => {}
            _ => self.invalid.store(true, Ordering::Relaxed),
        }
    }

    fn confirmed(&self, outcome: std::result::Result<(), axon_front_door::run::RunError>) -> bool {
        // The driver flattens commit errors. The wire observation supplies the refusal identity.
        matches!(outcome, Err(axon_front_door::run::RunError::Failed(_)))
            && self.refusals.load(Ordering::Relaxed) == 1
            && !self.invalid.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_exact_fresh_control_grant() {
        assert_eq!(
            control_grant(
                br#"{"ok":true,"admitted":true,"disposition":"admitted","epoch":1,"generation":1}"#
            ),
            Ok(())
        );
        assert_eq!(
            control_grant(
                br#"{"ok":true,"admitted":false,"disposition":"tracked","granted":true}"#
            ),
            Err(Rejection::ExecutionUsed)
        );
        for malformed in [
            br#"{"ok":true,"admitted":true,"disposition":"admitted","epoch":1,"generation":2}"#.as_slice(),
            br#"{"ok":false,"ok":true,"admitted":true,"disposition":"admitted","epoch":1,"generation":1}"#,
            br#"{"ok":true,"admitted":true,"disposition":"admitted","epoch":1,"generation":1,"granted":true}"#,
            br#"{"ok":false,"admitted":false,"error":"held","effect":"slot","reason":null}"#,
        ] {
            assert_eq!(control_grant(malformed), Err(Rejection::OutcomeUnknown));
        }
    }

    use axon_front_door::run::RunError;

    #[test]
    fn requires_one_exact_typed_stage_refusal_and_failing_driver() {
        let root = OutputRootV3::parse("r2://exchange/a/x/id/").unwrap();
        let scope = ScopeBinding::new(CountRole::Coordinator, "a/", "id").unwrap();
        let new = || ExecutionProbe::new(&root, &scope, "test-nonce").unwrap();
        let failed = || Err(RunError::Failed(STAGE_REFUSAL.into()));
        let refusal = |reason: &str| {
            Ok(CountReply::Rejected {
                reason: reason.into(),
                size: None,
            })
        };
        let request = |key: &str| CountRequest::Create {
            key: key.into(),
            body: "{}".into(),
        };
        let stage = request("x/id/_control/id/partial/_stage.json");
        let probe = new();
        assert!(!probe.confirmed(failed()));
        probe.observe(&stage, &refusal(STAGE_REFUSAL));
        assert!(!probe.confirmed(Ok(())));
        assert!(!probe.confirmed(Err(RunError::Cancelled(STAGE_REFUSAL.into()))));
        assert!(probe.confirmed(failed()));
        probe.observe(&stage, &refusal(STAGE_REFUSAL));
        assert!(!probe.confirmed(failed()));

        let probe = new();
        probe.observe(
            &request("x/id/_control/id/foreign/_stage.json"),
            &refusal(STAGE_REFUSAL),
        );
        assert!(!probe.confirmed(failed()));

        for reply in [
            refusal("proxy said durable_authority_required"),
            Err(CallError::Lost(STAGE_REFUSAL.into())),
            Err(CallError::BadReply(STAGE_REFUSAL.into())),
            Ok(CountReply::Created {
                etag: None,
                size: 2,
            }),
        ] {
            let probe = new();
            probe.observe(&stage, &reply);
            assert!(!probe.confirmed(failed()));
        }

        let probe = new();
        probe.observe(&stage, &refusal(STAGE_REFUSAL));
        probe.observe(
            &CountRequest::Get {
                key: probe.record.clone(),
            },
            &Err(CallError::Lost("read failed".into())),
        );
        assert!(!probe.confirmed(failed()));
    }

    #[test]
    fn reservation_requires_a_positive_checked_leaf_allowance() {
        assert!(reservation_receipt("profile", 1, 9, 10).is_err());
        assert!(reservation_receipt("profile", 1, 10, 10).is_err());
        let receipt = reservation_receipt("profile", 1, 11, 10).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&receipt).unwrap()["leaf_read_bytes"],
            1
        );
    }
}
