//! Opt-in private staging path through the named COUNT authority and signed leaf dispatcher.
use super::*;
use axon_scan_task::v3::{TaskEnvelopeV3, TaskResultV3};
use std::net::SocketAddr;

pub(super) const CONTROL_PLANNING_CAP: u64 = 16_384;
pub(super) const CONTROL_LEAF_CAP: u64 = 16_932;
const EXCHANGE_CAP: u64 = 65_536;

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

pub(super) fn control_grant(reply: &[u8]) -> std::result::Result<(u64, u64), Rejection> {
    match serde_json::from_slice(reply) {
        Ok(ControlAdmission::Admitted {
            ok: true,
            admitted: true,
            epoch: epoch @ 1,
            generation: generation @ 1,
        }) => Ok((epoch, generation)),
        Ok(ControlAdmission::Tracked {
            ok: true,
            admitted: false,
            granted: _granted,
        }) => Err(Rejection::ExecutionUsed),
        _ => match serde_json::from_slice::<serde_json::Value>(reply) {
            Ok(value)
                if value == json!({"ok": false, "error": "count_control_disabled"})
                    || value
                        == json!({"ok": false, "admitted": false, "error": "count_control_disabled"}) =>
            {
                Err(Rejection::ScopedAdmissionRefused)
            }
            Ok(value) if value == json!({"ok": false, "admitted": false, "error": "deadline"}) => {
                Err(Rejection::DeadlineExceeded)
            }
            Ok(value) if value == json!({"ok": false, "admitted": false, "error": "stopped"}) => {
                Err(Rejection::Stopped)
            }
            Ok(value)
                if [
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

pub(super) struct LeafPlan<'a> {
    pub(super) profile: &'a Profile,
    pub(super) manifest: &'a [Entry],
    pub(super) prefix: &'a str,
    pub(super) root: &'a OutputRootV3,
    pub(super) execution: &'a str,
    pub(super) planning_cap: u64,
}

pub(super) async fn plan_leaf(
    plan: LeafPlan<'_>,
    generation: u64,
    deadline_at_ms: u64,
    deadline: tokio::time::Instant,
) -> std::result::Result<(TaskEnvelopeV3, u64), Rejection> {
    if now_ms() >= deadline_at_ms || tokio::time::Instant::now() >= deadline {
        return Err(Rejection::DeadlineExceeded);
    }
    let LeafPlan {
        profile,
        manifest,
        prefix,
        root,
        execution,
        planning_cap,
    } = plan;
    let ops = Arc::new(TableOps::default());
    let memory = Arc::new(CountingObjectStore::bounded_capture(
        Arc::new(InMemory::new()),
        ops.clone(),
        planning_cap,
        deadline_at_ms,
    ));
    let frozen = Arc::new(object_store::prefix::PrefixStore::new(
        memory.clone(),
        prefix,
    ));
    let planned = async {
        capture_count(
            profile,
            manifest,
            deadline_at_ms,
            &memory,
            &ops,
            frozen,
            planning_cap,
        )
        .await?;
        let store: Arc<dyn object_store::ObjectStore> = memory;
        let binding = &profile.binding;
        let catalog = Catalog::parse(&format!("orders={}", binding.table_uri))
            .map_err(|_| Rejection::ScopeMismatch)?;
        let root = axon_front_door::run::execution_root(root, execution)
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
                let task = plan.partial_envelope(0, generation, &format!("f{generation}-i1"), deadline_at_ms)
                    .map_err(|_| Rejection::ExecutionFailed)?;
                Ok(task)
            })).await.map_err(|_| Rejection::ExecutionFailed)?
    };
    let task = tokio::time::timeout_at(deadline, planned)
        .await
        .map_err(|_| Rejection::DeadlineExceeded)??;
    Ok((task, ops.snapshot().bytes_read))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundAck {
    ok: bool,
    bound: bool,
}

pub(super) fn bind_ack(reply: &[u8]) -> std::result::Result<(), Rejection> {
    if matches!(
        serde_json::from_slice(reply),
        Ok(BoundAck {
            ok: true,
            bound: true
        })
    ) {
        return Ok(());
    }
    match serde_json::from_slice::<serde_json::Value>(reply) {
        Ok(value) if value == json!({"ok":false,"error":"stopped"}) => Err(Rejection::Stopped),
        Ok(value) if value == json!({"ok":false,"error":"deadline"}) => {
            Err(Rejection::DeadlineExceeded)
        }
        _ => Err(Rejection::OutcomeUnknown),
    }
}

pub(super) fn admit_request(
    root: &OutputRootV3,
    execution: &str,
    owner: &str,
    budget: Option<serde_json::Value>,
) -> serde_json::Value {
    let key_root = root.object_prefix();
    let mut request = json!({
        "scope": root.url(), "execution_id": execution, "owner": owner,
        "epoch": 1, "generation": 1,
        "slot_key": format!("{key_root}_ops/owners/{execution}"),
        "marker_key": format!("{key_root}_ops/running/{execution}~{owner}"),
    });
    if let Some(budget) = budget {
        request["budget"] = budget;
    }
    request
}

pub(super) fn budget_request(profile: &str, owner: &str, deadline: u64) -> serde_json::Value {
    json!({
        "profile_sha256": profile, "owner_sha256": owner, "deadline_at_ms": deadline,
        "reserved_table_read_bytes": CONTROL_PLANNING_CAP + CONTROL_LEAF_CAP,
        "planning_read_bytes": CONTROL_PLANNING_CAP, "leaf_read_bytes": CONTROL_LEAF_CAP,
    })
}

pub(super) fn dispatch_binding(
    root: &OutputRootV3,
    owner: &str,
    profile: &str,
    grant: (u64, u64),
    deadline: u64,
    identity: &axon_scan_task::v3::TaskIdentityV3,
    task: &[u8],
) -> serde_json::Value {
    json!({
        "scope": root.url(), "epoch": grant.0, "generation": grant.1,
        "owner_sha256": owner, "profile_sha256": profile,
        "deadline_at_ms": deadline, "leaf_read_bytes": CONTROL_LEAF_CAP,
        "task_sha256": sha256_hex(task), "task_bytes": task.len(), "identity": identity,
    })
}

// deploy::with_control resolves CONTROL over OUTPUT over the shared AWS settings.
const RAW_CONTROL_SETTINGS: &[&str] = &[
    "CONTROL",
    "CONTROL_BUCKET",
    "CONTROL_LOCAL_STORE_ROOT",
    "CONTROL_AWS_ENDPOINT",
    "CONTROL_AWS_REGION",
    "CONTROL_AWS_ACCESS_KEY_ID",
    "CONTROL_AWS_SECRET_ACCESS_KEY",
    "CONTROL_AWS_ALLOW_HTTP",
    "CONTROL_ACCESS_KEY_ID",
    "CONTROL_SECRET_ACCESS_KEY",
    "CONTROL_READ_ACCESS_KEY_ID",
    "CONTROL_READ_SECRET_ACCESS_KEY",
    "ENABLE_TEST_LOCAL_STORE",
    "OUTPUT_URI_PREFIX",
    "OUTPUT_LOCAL_STORE_ROOT",
    "OUTPUT_AWS_ENDPOINT",
    "OUTPUT_AWS_REGION",
    "OUTPUT_AWS_ACCESS_KEY_ID",
    "OUTPUT_AWS_SECRET_ACCESS_KEY",
    "OUTPUT_AWS_ALLOW_HTTP",
    "OUTPUT_S3_ENDPOINT",
    "OUTPUT_ACCESS_KEY_ID",
    "OUTPUT_SECRET_ACCESS_KEY",
];

pub(super) struct AuthorityAdmission {
    pub(super) bytes: u64,
    root: OutputRootV3,
    prefix: String,
    loopback: SocketAddr,
    owner_sha: String,
    signer: axon_leaf_client::LeafClient,
    client: reqwest::Client,
}

impl AuthorityAdmission {
    pub(super) fn configure(
        profile: &Profile,
        profile_sha: &str,
        manifest: &[Entry],
        deployment: axon_front_door::deploy::Lookup<'_>,
    ) -> Result<Option<Self>> {
        match deployment("COUNT_AUTHORITY_ADMISSION").as_deref() {
            None | Some("0") => return Ok(None),
            Some("1") => {}
            _ => return Err("invalid COUNT authority admission opt-in".into()),
        }
        use axon_front_door::deploy::{AWS_SETTINGS, CREDENTIAL_DISCOVERY};
        if RAW_CONTROL_SETTINGS
            .iter()
            .chain(AWS_SETTINGS)
            .chain(CREDENTIAL_DISCOVERY)
            .any(|name| deployment(name).is_some())
        {
            return Err("COUNT authority admission forbids raw CONTROL settings".into());
        }
        let hosted = profile
            .hosted
            .as_ref()
            .ok_or("COUNT authority requires a hosted profile")?;
        let (prefix, _, bytes) = count_plan(profile, manifest, hosted.planning_read_bytes)?;
        let root = OutputRootV3::parse(&hosted.output_root)?;
        let owner = &profile.binding.enforcement_owner;
        if profile.binding.delta_version != 0
            || hosted.planning_read_bytes != CONTROL_PLANNING_CAP
            || bytes != CONTROL_PLANNING_CAP + CONTROL_LEAF_CAP
            || root.url() != hosted.output_root
            || !root.url().starts_with("r2://")
            || owner.is_empty()
            || owner.len() > 128
            || !owner
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        {
            return Err("profile is outside the bounded COUNT authority contract".into());
        }
        let loopback: SocketAddr = deployment("COUNT_LOOPBACK_LISTEN")
            .ok_or("missing COUNT loopback socket")?
            .parse()?;
        if !loopback.ip().is_loopback() || loopback.port() == 0 {
            return Err("COUNT authority requires a loopback socket".into());
        }
        let owner_sha = sha256_hex(owner.as_bytes());
        let signer = axon_leaf_client::LeafClient::count(
            format!("http://{loopback}"),
            deployment("LEAF_SHARED_SECRET").ok_or("missing task secret")?,
            CONTROL_LEAF_CAP,
            &deployment("COUNT_DISPATCH_HMAC_KEY").ok_or("missing COUNT dispatch key")?,
            owner_sha.clone(),
            profile_sha,
        )?;
        Ok(Some(Self {
            bytes,
            root,
            prefix,
            loopback,
            owner_sha,
            signer,
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .build()?,
        }))
    }

    pub(super) async fn run(
        &self,
        ingress: &Ingress,
        deadline_at_ms: u64,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Response, Rejection> {
        let profile = &ingress.profile;
        let execution = &profile.binding.execution_id;
        let admit = admit_request(
            &self.root,
            execution,
            &profile.binding.enforcement_owner,
            Some(budget_request(
                &ingress.profile_sha,
                &self.owner_sha,
                deadline_at_ms,
            )),
        );
        let reply = self
            .call(
                self.post("/v1/count-admit").json(&admit).send(),
                deadline,
                1024,
            )
            .await?;
        let grant = control_grant(&reply)?;
        let (task, _) = plan_leaf(
            LeafPlan {
                profile,
                manifest: &ingress.manifest,
                prefix: &self.prefix,
                root: &self.root,
                execution,
                planning_cap: CONTROL_PLANNING_CAP,
            },
            grant.1,
            deadline_at_ms,
            deadline,
        )
        .await?;
        let bytes = serde_json::to_vec(&task).map_err(|_| Rejection::ExecutionFailed)?;
        let bind = dispatch_binding(
            &self.root,
            &self.owner_sha,
            &ingress.profile_sha,
            grant,
            deadline_at_ms,
            &task.identity,
            &bytes,
        );
        let reply = self
            .call(
                self.post("/v1/count-bind").json(&bind).send(),
                deadline,
                1024,
            )
            .await?;
        bind_ack(&reply)?;

        let mut request = self
            .post("/v3/count")
            .header("x-axon-count-epoch", grant.0)
            .header("x-axon-count-generation", grant.1)
            .body(bytes)
            .build()
            .map_err(|_| Rejection::ExecutionFailed)?;
        self.signer
            .sign_count_request(&mut request)
            .map_err(|_| Rejection::ExecutionFailed)?;
        let reply = self
            .call(self.client.execute(request), deadline, 64 * 1024)
            .await?;
        let result: TaskResultV3 =
            serde_json::from_slice(&reply).map_err(|_| Rejection::OutcomeUnknown)?;
        result
            .validate_for(&task)
            .map_err(|_| Rejection::OutcomeUnknown)?;
        if result.outcome.is_err() {
            return Err(Rejection::ExecutionFailed);
        }
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({"state": "leaf_completed"})),
        )
            .into_response())
    }

    fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.client
            .post(format!("http://{}{path}", self.loopback))
            .header(header::CONTENT_TYPE, "application/json")
    }

    async fn call(
        &self,
        send: impl std::future::Future<Output = std::result::Result<reqwest::Response, reqwest::Error>>,
        deadline: tokio::time::Instant,
        limit: usize,
    ) -> std::result::Result<Vec<u8>, Rejection> {
        if tokio::time::Instant::now() >= deadline {
            return Err(Rejection::DeadlineExceeded);
        }
        let result = tokio::time::timeout_at(deadline, async {
            let mut response = send.await.map_err(|_| Rejection::OutcomeUnknown)?;
            let status = response.status();
            let mut body = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| Rejection::OutcomeUnknown)?
            {
                if chunk.len() > limit - body.len() {
                    return Err(Rejection::OutcomeUnknown);
                }
                body.extend_from_slice(&chunk);
            }
            match status {
                StatusCode::OK => Ok(body),
                StatusCode::SERVICE_UNAVAILABLE
                    if serde_json::from_slice::<serde_json::Value>(&body)
                        .is_ok_and(|v| v == json!({"error": "stopped"})) =>
                {
                    Err(Rejection::Stopped)
                }
                _ => Err(Rejection::OutcomeUnknown),
            }
        })
        .await
        .map_err(|_| Rejection::OutcomeUnknown)?;
        if tokio::time::Instant::now() >= deadline {
            return Err(Rejection::OutcomeUnknown);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_exact_bind_acknowledgement() {
        assert_eq!(bind_ack(br#"{"ok":true,"bound":true}"#), Ok(()));
        for reply in [
            br#"{"ok":false,"ok":true,"bound":true}"#.as_slice(),
            br#"{"ok":true}"#,
            br#"{"ok":true,"bound":true,"extra":null}"#,
        ] {
            assert_eq!(bind_ack(reply), Err(Rejection::OutcomeUnknown));
        }
    }
}
