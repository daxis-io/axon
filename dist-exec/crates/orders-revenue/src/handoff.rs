//! Private same-origin ingress for one pre-authorized, single-use Delta count.
use super::*;
use arrow_ipc::writer::StreamWriter;
use axon_front_door::api::{ErrorBodyV1, QueryRequestV1, MAX_REQUEST_BYTES};
use axon_object_commit::synthetic::{self, Entry};
use axum::{
    body::to_bytes,
    extract::{Request, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde::Serialize;
use std::sync::atomic::Ordering;
use subtle::ConstantTimeEq;

const SQL: &str = "SELECT COUNT(*) AS row_count FROM axon_table";
const PATH: &str = "/private/v1/authorized-count";
const IPC: &str = "application/vnd.apache.arrow.stream";
const MAX_WALL_MS: u64 = 10_000;
const MAX_IPC_BYTES: u64 = 4096;
const MAX_RESULT_PART_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Resource {
    connection_id: String,
    provider_namespace: String,
    provider_object_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    execution_id: String,
    enforcement_owner: String,
    scope_id: String,
    policy_decision_id: String,
    resource: Resource,
    table_uri: String,
    delta_version: u64,
    active_snapshot_sha256: String,
    manifest_sha256: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    port: u16,
    bearer_sha256: String,
    source_directory: PathBuf,
    manifest_json: String,
    binding: Binding,
    deadline_at_ms: u64,
    max_scan_bytes: u64,
    max_arrow_ipc_bytes: u64,
    hosted: Option<HostedCount>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HostedCount {
    plan: CountPlan,
    planning_read_bytes: u64,
    output_root: String,
    control_bucket: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CountPlan {
    OneWasmScanOneNativeCountReducer,
}

struct HostedAdmission {
    bytes: u64,
    planning_cap: u64,
    deployed_cap: u64,
    budget: RequestBudgetV1,
    wall_ms: u64,
    reservation_key: String,
    store: Arc<CountingObjectStore>,
    table_ops: Arc<TableOps>,
    table_prefix: String,
    coordinator: Arc<FrontDoor>,
    secret: String,
    root: OutputRootV3,
    output: Arc<dyn CommitStore>,
}

impl HostedAdmission {
    fn configure(
        profile: &Profile,
        profile_sha: &str,
        hosted: &HostedCount,
        entries: &[Entry],
        deployment: axon_front_door::deploy::Lookup<'_>,
    ) -> Result<Self> {
        use axon_scan_task::{location::TableRoot, v3::MAX_KEY_BYTES_V3};
        let b = &profile.binding;
        let table = TableRoot::parse(&b.table_uri)?;
        let prefix = table.object_prefix();
        let (manifest, _, tail) = synthetic::split(&prefix)?.ok_or(MISMATCH)?;
        if table.url().as_str() != b.table_uri
            || manifest != b.manifest_sha256
            || !tail.is_empty()
            || !synthetic::digest(&b.execution_id)
        {
            return Err(MISMATCH.into());
        }
        let pin = b.delta_version;
        let file = entries
            .last()
            .filter(|file| file.path.ends_with(".parquet"))
            .ok_or(MISMATCH)?;
        if entries.len() as u64 != pin + 2
            || entries[..entries.len() - 1]
                .iter()
                .enumerate()
                .any(|(i, e)| {
                    e.path != format!("_delta_log/{i:020}.json") || e.byte_size > 256 * 1024
                })
        {
            return Err(
                "expected one active data file and the complete numbered log prefix".into(),
            );
        }
        let active = [(file.path.as_str(), file.byte_size, file.sha256.as_str())];
        if sha256_hex(&serde_json::to_vec(&(pin, active))?) != b.active_snapshot_sha256 {
            return Err(MISMATCH.into());
        }
        let source_bytes = entries
            .iter()
            .try_fold(0u64, |n, entry| n.checked_add(entry.byte_size as u64))
            .ok_or(Refusal("LIMIT_EXCEEDED"))?;
        let p = hosted.planning_read_bytes;
        let leaf_bytes = (synthetic::MAX_MANIFEST as u64)
            .checked_add(file.byte_size as u64)
            .ok_or(Refusal("LIMIT_EXCEEDED"))?;
        let bytes = p
            .checked_add(leaf_bytes)
            .filter(|_| p >= source_bytes)
            .ok_or(Refusal("LIMIT_EXCEEDED"))?;

        let table_ops = Arc::new(TableOps::default());
        let store = Arc::new(CountingObjectStore::bounded_memory(
            Arc::new(InMemory::new()),
            table_ops.clone(),
            p,
        ));
        let internal_secret = uuid::Uuid::new_v4().to_string();
        let env = |key: &str| match key {
            "COORDINATOR_SECRET" => Some(internal_secret.clone()),
            _ => deployment(key),
        };
        let owner = sha256_hex(b.enforcement_owner.as_bytes());
        let cfg = axon_front_door::deploy::for_count(
            &env,
            store.clone(),
            table_ops.clone(),
            leaf_bytes,
            owner.clone(),
            profile_sha,
        )?;
        if cfg.catalog.uris().count() != 1
            || cfg.catalog.uri("orders") != Some(b.table_uri.as_str())
            || cfg.run.authorized.url() != hosted.output_root
            || hosted.control_bucket.is_empty()
            || env("CONTROL_BUCKET").as_deref() != Some(hosted.control_bucket.as_str())
        {
            return Err("COUNT profile and deployment scope differ".into());
        }
        // Stable across bearer rotation, deadline changes and replacement coordinators.
        let reservation_key = format!(
            "{}_ops/count-admission-v1/{owner}/{}",
            cfg.run.authorized.object_prefix(),
            b.execution_id
        );
        if reservation_key.len() > MAX_KEY_BYTES_V3 {
            return Err("COUNT reservation key too long".into());
        }
        Ok(Self {
            bytes,
            reservation_key,
            store,
            table_ops,
            table_prefix: prefix,
            planning_cap: p,
            deployed_cap: cfg.guard.per_execution.max_scan_bytes,
            wall_ms: (cfg.guard.per_execution.max_wall_seconds * 1000.0) as u64,
            budget: RequestBudgetV1::from(&cfg.guard.per_execution.lowered_by(Some(
                &RequestBudgetV1 {
                    max_retries: Some(0),
                    ..Default::default()
                },
            ))),
            secret: cfg.coordinator_secret.clone(),
            root: cfg.run.authorized.clone(),
            output: cfg.run.output.clone(),
            coordinator: FrontDoor::new(cfg),
        })
    }

    async fn reserve(
        &self,
        profile_sha: &str,
        deadline_at_ms: u64,
    ) -> std::result::Result<(), Rejection> {
        use axon_object_commit::{read_stop, PutIfAbsent};
        match read_stop(self.output.as_ref(), &self.root).await {
            Ok(None) => {}
            _ => return Err(Rejection::Stopped),
        }
        if now_ms() >= deadline_at_ms {
            return Err(Rejection::DeadlineExceeded);
        }
        let receipt = serde_json::to_vec(&json!({
            "profile_sha256": profile_sha,
            "deadline_at_ms": deadline_at_ms,
            "reserved_table_read_bytes": self.bytes,
            "planning_read_bytes": self.planning_cap,
            "leaf_read_bytes": self.bytes - self.planning_cap,
        }))
        .map_err(|_| Rejection::ExecutionFailed)?;
        match self
            .output
            .put_if_absent(&self.reservation_key, receipt.into())
            .await
        {
            Ok(PutIfAbsent::Created) => Ok(()),
            Ok(PutIfAbsent::AlreadyExists(_)) => Err(Rejection::ExecutionUsed),
            Err(_) => Err(Rejection::OutcomeUnknown),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestV1 {
    binding: Binding,
    deadline_at_ms: u64,
    sql: String,
    max_scan_bytes: Option<u64>,
    max_arrow_ipc_bytes: Option<u64>,
    max_result_rows: Option<u64>,
    max_preview_string_bytes: Option<u64>,
}

struct Ingress {
    profile: Profile,
    used_marker: PathBuf,
    profile_sha: String,
    hosted: Option<HostedAdmission>,
    manifest: Vec<Entry>,
    count_ipc_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Rejection {
    AccessDenied,
    ScopeMismatch,
    SnapshotMismatch,
    DeadlineExceeded,
    ReadLimitExceeded,
    OutputLimitExceeded,
    UnsupportedShape,
    ExecutionUsed,
    ExecutionFailed,
    OutcomeUnknown,
    Stopped,
}

impl IntoResponse for Rejection {
    fn into_response(self) -> Response {
        let status = match self {
            Self::AccessDenied | Self::ScopeMismatch => StatusCode::FORBIDDEN,
            Self::SnapshotMismatch | Self::ExecutionUsed => StatusCode::CONFLICT,
            Self::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            Self::ReadLimitExceeded | Self::OutputLimitExceeded => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnsupportedShape => StatusCode::UNPROCESSABLE_ENTITY,
            Self::ExecutionFailed | Self::OutcomeUnknown => StatusCode::BAD_GATEWAY,
            Self::Stopped => StatusCode::SERVICE_UNAVAILABLE,
        };
        (
            status,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"error": self})),
        )
            .into_response()
    }
}

impl Profile {
    fn load(file: &str, sha: &str) -> Result<Self> {
        if !local_worker::private_file(&std::fs::symlink_metadata(file)?) {
            return Err("expected a private handoff profile".into());
        }
        let mut bytes = Vec::new();
        std::fs::File::open(file)?
            .take(65537)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 65536 || sha256_hex(&bytes) != sha {
            return Err(MISMATCH.into());
        }
        let profile: Self = serde_json::from_slice(&bytes)?;
        let b = &profile.binding;
        if !profile.source_directory.is_absolute()
            || !synthetic::digest(&profile.bearer_sha256)
            || !synthetic::digest(&b.active_snapshot_sha256)
            || !synthetic::digest(&b.manifest_sha256)
            || b.delta_version > 15
            || !axon_front_door::api::valid_execution_id(&b.execution_id)
            || [
                &b.enforcement_owner,
                &b.scope_id,
                &b.policy_decision_id,
                &b.table_uri,
                &b.resource.connection_id,
                &b.resource.provider_namespace,
                &b.resource.provider_object_id,
            ]
            .iter()
            .any(|value| value.trim().is_empty())
            || !(1..=MAX_SOURCE_BYTES).contains(&profile.max_scan_bytes)
            || !(1..=MAX_IPC_BYTES).contains(&profile.max_arrow_ipc_bytes)
        {
            return Err("invalid handoff profile".into());
        }
        Ok(profile)
    }

    fn validate(&self, request: &RequestV1) -> std::result::Result<(), Rejection> {
        let asked = &request.binding;
        let trusted = &self.binding;
        if asked.resource != trusted.resource
            || asked.scope_id != trusted.scope_id
            || asked.policy_decision_id != trusted.policy_decision_id
            || asked.enforcement_owner != trusted.enforcement_owner
            || asked.execution_id != trusted.execution_id
        {
            return Err(Rejection::ScopeMismatch);
        }
        if asked != trusted {
            return Err(Rejection::SnapshotMismatch);
        }
        if request.sql.trim() != SQL {
            return Err(Rejection::UnsupportedShape);
        }
        Ok(())
    }
}

async fn receive(
    State(state): State<Arc<Ingress>>,
    request: Request,
) -> std::result::Result<Response, Rejection> {
    let profile = &state.profile;
    let bearer = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| synthetic::digest(value))
        .ok_or(Rejection::AccessDenied)?;
    if !bool::from(
        sha256_hex(bearer.as_bytes())
            .as_bytes()
            .ct_eq(profile.bearer_sha256.as_bytes()),
    ) {
        return Err(Rejection::AccessDenied);
    }

    let arrival = now_ms();
    let wall_ms = state
        .hosted
        .as_ref()
        .map_or(MAX_WALL_MS, |h| h.wall_ms.min(MAX_WALL_MS));
    let deadline = profile.deadline_at_ms.min(arrival.saturating_add(wall_ms));
    if deadline <= arrival {
        return Err(Rejection::DeadlineExceeded);
    }
    let body_deadline = tokio::time::Instant::now() + Duration::from_millis(deadline - arrival);
    let body = tokio::time::timeout_at(
        body_deadline,
        to_bytes(request.into_body(), MAX_REQUEST_BYTES),
    )
    .await
    .map_err(|_| Rejection::DeadlineExceeded)?
    .map_err(|_| Rejection::UnsupportedShape)?;
    let request: RequestV1 =
        serde_json::from_slice(&body).map_err(|_| Rejection::UnsupportedShape)?;
    let now = now_ms();
    let deadline_at_ms = deadline.min(request.deadline_at_ms);
    if deadline_at_ms <= now {
        return Err(Rejection::DeadlineExceeded);
    }
    profile.validate(&request)?;
    let scan_cap = profile
        .max_scan_bytes
        .min(request.max_scan_bytes.unwrap_or(u64::MAX));
    let ipc_cap = profile
        .max_arrow_ipc_bytes
        .min(request.max_arrow_ipc_bytes.unwrap_or(u64::MAX));
    if scan_cap == 0
        || state
            .hosted
            .as_ref()
            .is_some_and(|hosted| hosted.bytes > scan_cap.min(hosted.deployed_cap))
    {
        return Err(Rejection::ReadLimitExceeded);
    }
    if ipc_cap < state.count_ipc_bytes
        || request.max_result_rows == Some(0)
        || request.max_preview_string_bytes == Some(0)
    {
        return Err(Rejection::OutputLimitExceeded);
    }
    let result = tokio::time::timeout_at(
        body_deadline
            .min(tokio::time::Instant::now() + Duration::from_millis(deadline_at_ms - now)),
        async {
            if let Some(hosted) = &state.hosted {
                hosted.reserve(&state.profile_sha, deadline_at_ms).await?;
            } else {
                tokio::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&state.used_marker)
                    .await
                    .map_err(|error| match error.kind() {
                        io::ErrorKind::AlreadyExists => Rejection::ExecutionUsed,
                        _ => Rejection::ExecutionFailed,
                    })?;
            }
            if now_ms() >= deadline_at_ms {
                return Err(Rejection::DeadlineExceeded);
            }
            execute_count(
                profile,
                &state.manifest,
                deadline_at_ms,
                scan_cap,
                state.hosted.as_ref(),
            )
            .await
        },
    )
    .await
    .map_err(|_| Rejection::DeadlineExceeded)??;
    let count = validate_count(&result.batch)?;
    if count.to_string().len() as u64 > request.max_preview_string_bytes.unwrap_or(u64::MAX) {
        return Err(Rejection::OutputLimitExceeded);
    }
    let bytes = encode_count(count).map_err(|_| Rejection::ExecutionFailed)?;
    if bytes.len() as u64 > ipc_cap {
        return Err(Rejection::OutputLimitExceeded);
    }
    if now_ms() >= deadline_at_ms {
        return Err(Rejection::DeadlineExceeded);
    }
    let mut response = (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::CONTENT_TYPE, IPC),
        ],
        bytes,
    )
        .into_response();
    for (key, value) in [
        ("x-axon-execution-id", profile.binding.execution_id.clone()),
        (
            "x-axon-snapshot-manifest",
            profile.binding.manifest_sha256.clone(),
        ),
        (
            "x-axon-snapshot-version",
            profile.binding.delta_version.to_string(),
        ),
        ("x-axon-scan-bytes", result.scan_bytes.to_string()),
        ("x-axon-snapshot-files", result.files.to_string()),
        (
            "x-axon-leaf-invocations",
            result.leaf_invocations.to_string(),
        ),
        (
            "x-axon-native-invocations",
            result.native_invocations.to_string(),
        ),
    ] {
        response
            .headers_mut()
            .insert(key, value.parse().map_err(|_| Rejection::ExecutionFailed)?);
    }
    Ok(response)
}

// A single non-null Int64 has the same encoded size for every count.
fn encode_count(count: i64) -> Result<Vec<u8>> {
    let values: arrow_array::ArrayRef = Arc::new(Int64Array::from(vec![count]));
    let batch = RecordBatch::try_from_iter_with_nullable([("row_count", values, false)])?;
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &batch.schema())?;
    writer.write(&batch)?;
    writer.finish()?;
    drop(writer);
    Ok(bytes)
}

fn validate_count(batch: &RecordBatch) -> std::result::Result<i64, Rejection> {
    if batch.num_columns() != 1
        || batch.num_rows() != 1
        || batch.schema().field(0).name() != "row_count"
        || batch.schema().field(0).is_nullable()
    {
        return Err(Rejection::ExecutionFailed);
    }
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|counts| counts.is_valid(0) && counts.value(0) >= 0)
        .map(|counts| counts.value(0))
        .ok_or(Rejection::ExecutionFailed)
}

struct CountResult {
    batch: RecordBatch,
    scan_bytes: u64,
    files: u64,
    leaf_invocations: u64,
    native_invocations: u64,
}

async fn execute_count(
    profile: &Profile,
    manifest: &[Entry],
    deadline_at_ms: u64,
    scan_cap: u64,
    hosted: Option<&HostedAdmission>,
) -> std::result::Result<CountResult, Rejection> {
    let binding = &profile.binding;
    let (table_ops, store, frozen, p) = if let Some(hosted) = hosted {
        let frozen: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::prefix::PrefixStore::new(
                hosted.store.clone(),
                hosted.table_prefix.as_str(),
            ));
        (
            hosted.table_ops.clone(),
            hosted.store.clone(),
            frozen,
            hosted.planning_cap,
        )
    } else {
        let ops = Arc::new(TableOps::default());
        let store = Arc::new(CountingObjectStore::bounded_memory(
            Arc::new(InMemory::new()),
            ops.clone(),
            scan_cap,
        ));
        (
            ops,
            store.clone(),
            store as Arc<dyn object_store::ObjectStore>,
            scan_cap,
        )
    };
    let mut remaining = p;
    let identity = freeze(
        &profile.source_directory,
        binding.delta_version,
        &binding.active_snapshot_sha256,
        &binding.manifest_sha256,
        frozen,
        &mut remaining,
        Some(ScopedBundle {
            manifest,
            meter: &store,
            deadline_at_ms: Some(deadline_at_ms),
        }),
    )
    .await
    .map_err(|e| {
        if now_ms() >= deadline_at_ms {
            Rejection::DeadlineExceeded
        } else if table_ops.read_limit_exceeded.load(Ordering::Relaxed)
            || matches!(e.downcast_ref::<Refusal>(), Some(Refusal("LIMIT_EXCEEDED")))
        {
            Rejection::ReadLimitExceeded
        } else {
            Rejection::SnapshotMismatch
        }
    })?;
    let remaining = scan_cap - table_ops.snapshot().bytes_read;
    let mut servers = tokio::task::JoinSet::new();
    let (door, secret, root, output) = if let Some(hosted) = hosted {
        let door = super::serve(app(hosted.coordinator.clone()), &mut servers)
            .await
            .map_err(|_| Rejection::ExecutionFailed)?;
        (
            door,
            hosted.secret.clone(),
            hosted.root.clone(),
            hosted.output.clone(),
        )
    } else {
        if remaining == 0 {
            return Err(Rejection::ReadLimitExceeded);
        }
        loopback(store, true, table_ops.clone(), &mut servers)
            .await
            .map_err(|_| Rejection::ExecutionFailed)?
    };
    let left = deadline_at_ms.saturating_sub(now_ms());
    if left == 0 {
        return Err(Rejection::DeadlineExceeded);
    }

    let query = QueryRequestV1 {
        execution_id: binding.execution_id.clone(),
        deadline_ms: left,
        deadline_at_ms: Some(deadline_at_ms),
        expected_fixture_root: None,
        budget: Some(hosted.map_or_else(
            || RequestBudgetV1 {
                max_scan_bytes: Some(remaining),
                max_tasks: Some(128),
                max_parts: Some(128),
                max_retries: Some(0),
                ..Default::default()
            },
            |h| h.budget.clone(),
        )),
        query: QuerySpecV1::Aggregate(AggregateQueryV1 {
            input: InputV1 {
                table: "orders".into(),
                projection: vec!["value".into()],
                snapshot_version: Some(binding.delta_version),
                target_task_bytes: None,
                predicate: Vec::new(),
            },
            group_by: Vec::new(),
            aggregates: vec![AggregateV1 {
                func: AggFuncV1::CountStar,
                column: None,
                alias: "row_count".into(),
            }],
            partitions: 1,
        }),
    };
    let response = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| Rejection::ExecutionFailed)?
        .post(format!("{door}/v1/queries"))
        .header(COORDINATOR_SECRET_HEADER, secret)
        .json(&query)
        .send()
        .await
        .map_err(|_| Rejection::ExecutionFailed)?;
    if now_ms() >= deadline_at_ms {
        return Err(Rejection::DeadlineExceeded);
    }
    if table_ops.read_limit_exceeded.load(Ordering::Relaxed) {
        return Err(Rejection::ReadLimitExceeded);
    }
    if !response.status().is_success() {
        let error: ErrorBodyV1 = response
            .json()
            .await
            .map_err(|_| Rejection::ExecutionFailed)?;
        return Err(
            match front_door_refusal(&error.error, error.detail.as_ref()) {
                Some(Refusal("DEADLINE_EXCEEDED")) => Rejection::DeadlineExceeded,
                Some(Refusal("LIMIT_EXCEEDED")) => Rejection::ReadLimitExceeded,
                Some(Refusal("UNSUPPORTED_ENFORCEMENT")) => Rejection::UnsupportedShape,
                Some(Refusal("STOPPED")) => Rejection::Stopped,
                _ if hosted.is_some() && error.error == "outcome_unknown" => {
                    Rejection::OutcomeUnknown
                }
                _ if hosted.is_some() && error.error == "plan_refused" => {
                    Rejection::UnsupportedShape
                }
                _ => Rejection::ExecutionFailed,
            },
        );
    }
    let answer: QueryResponseV1 = response
        .json()
        .await
        .map_err(|_| Rejection::ExecutionFailed)?;
    let ManifestRefV1::Reduce(seal) = answer.manifest else {
        return Err(Rejection::ExecutionFailed);
    };
    if answer.execution_id != binding.execution_id
        || answer.state != "published"
        || answer.deadline_at_ms != deadline_at_ms
        || answer.estimate.snapshot_versions != [binding.delta_version]
        || seal.execution_id != binding.execution_id
        || seal.output_root != format!("{}x/{}/", root.url(), binding.execution_id)
    {
        return Err(Rejection::SnapshotMismatch);
    }
    if hosted.is_some()
        && (answer.metrics.leaf_invocations != 1 || answer.metrics.native_invocations != 1)
    {
        return Err(Rejection::ExecutionFailed);
    }
    if answer.metrics.result_rows != 1
        || answer.metrics.result_parts != 1
        || answer.metrics.result_bytes > MAX_RESULT_PART_BYTES
    {
        return Err(Rejection::OutputLimitExceeded);
    }
    let (batch, _, totals) = axon_dist_harness::read_reduce_bounded(
        output.as_ref(),
        &seal,
        &root,
        MAX_RESULT_PART_BYTES,
    )
    .await
    .map_err(|_| Rejection::OutcomeUnknown)?;
    if totals.rows != answer.metrics.result_rows
        || totals.bytes != answer.metrics.result_bytes
        || totals.parts != answer.metrics.result_parts
    {
        return Err(Rejection::ExecutionFailed);
    }
    Ok(CountResult {
        batch,
        scan_bytes: hosted.map_or_else(|| table_ops.snapshot().bytes_read, |h| h.bytes),
        leaf_invocations: answer.metrics.leaf_invocations,
        native_invocations: answer.metrics.native_invocations,
        files: identity["file_count"]
            .as_u64()
            .ok_or(Rejection::SnapshotMismatch)?,
    })
}

pub(super) async fn serve(file: &str, sha: &str) -> Result<()> {
    // The private task pool uses loopback HTTP. Its default HTTP client can inherit system proxies.
    if [
        "http_proxy",
        "HTTP_PROXY",
        "all_proxy",
        "ALL_PROXY",
        "https_proxy",
        "HTTPS_PROXY",
    ]
    .iter()
    .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
    {
        return Err("authorized handoff requires direct loopback transport".into());
    }
    let profile = Profile::load(file, sha)?;
    let manifest = synthetic::entries(
        profile.manifest_json.as_bytes(),
        &profile.binding.manifest_sha256,
    )?;
    let parent = std::path::Path::new(file)
        .parent()
        .ok_or("missing profile parent")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = std::fs::symlink_metadata(parent)?;
        if !meta.is_dir() || meta.permissions().mode() & 0o077 != 0 {
            return Err("expected a private handoff profile directory".into());
        }
    }
    let used_marker = parent.join(format!(".{}.used", profile.bearer_sha256));
    let hosted = profile
        .hosted
        .as_ref()
        .map(|h| {
            HostedAdmission::configure(&profile, sha, h, &manifest, &|key| std::env::var(key).ok())
        })
        .transpose()?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", profile.port)).await?;
    println!("{}", listener.local_addr()?);
    let router = Router::new()
        .route(PATH, post(receive))
        .with_state(Arc::new(Ingress {
            profile,
            used_marker,
            profile_sha: sha.into(),
            hosted,
            manifest,
            count_ipc_bytes: encode_count(0)?.len() as u64,
        }));
    axum::serve(listener, router).await?;
    Ok(())
}

/// The manifest parser allows only flat data names and numbered commits under _delta_log.
#[cfg(unix)]
pub(super) async fn read_scoped_object(
    directory: &std::path::Path,
    path: &str,
    size: usize,
    deadline_at_ms: Option<u64>,
) -> Result<Vec<u8>> {
    use rustix::fs::{open, openat, Mode, OFlags};
    let directory = directory.to_path_buf();
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || -> Result<_> {
        let file_flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
        let dir_flags = file_flags | OFlags::DIRECTORY;
        let root = open(directory, dir_flags, Mode::empty())?;
        let fd = if let Some((subdir, file)) = path.split_once('/') {
            let logs = openat(&root, subdir, dir_flags, Mode::empty())?;
            openat(&logs, file, file_flags, Mode::empty())?
        } else {
            openat(&root, path, file_flags, Mode::empty())?
        };
        let file = std::fs::File::from(fd);
        let meta = file.metadata()?;
        if !meta.is_file() || meta.len() != size as u64 {
            return Err(MISMATCH.into());
        }
        let mut bytes = Vec::with_capacity(size);
        let mut reader = file.take(size as u64);
        let mut chunk = [0; 16 * 1024];
        loop {
            if deadline_at_ms.is_some_and(|deadline| now_ms() >= deadline) {
                return Err(Refusal("DEADLINE_EXCEEDED").into());
            }
            match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => bytes.extend_from_slice(&chunk[..n]),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Ok(bytes)
    })
    .await?
}

#[cfg(not(unix))]
pub(super) async fn read_scoped_object(
    _directory: &std::path::Path,
    _path: &str,
    _size: usize,
    _deadline_at_ms: Option<u64>,
) -> Result<Vec<u8>> {
    Err("scoped bundle reads require Unix directory handles".into())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn count_reserves_before_capture_and_keeps_failed_admission_spent() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let guard = dir.path().join("guard.json");
        std::fs::write(
            &guard,
            include_str!("../../front-door/config/spend-guard.local.json"),
        )?;
        let pricing = dir.path().join("pricing.json");
        std::fs::write(
            &pricing,
            include_str!("../../front-door/config/pricing.json"),
        )?;
        let file_hash = sha256_hex(b"x");
        let manifest_json = serde_json::to_string(&json!([
            {"byte_size":1,"path":"_delta_log/00000000000000000000.json","sha256":file_hash},
            {"byte_size":1,"path":"a.parquet","sha256":file_hash}
        ]))?;
        let manifest_sha256 = sha256_hex(manifest_json.as_bytes());
        let binding = Binding {
            execution_id: "a".repeat(64),
            enforcement_owner: "owner".into(),
            scope_id: "scope".into(),
            policy_decision_id: "policy".into(),
            resource: Resource {
                connection_id: "connection".into(),
                provider_namespace: "tables".into(),
                provider_object_id: "fixture".into(),
            },
            table_uri: format!(
                "r2://tables/{}{manifest_sha256}/{}/",
                synthetic::NAMESPACE,
                "b".repeat(64)
            ),
            delta_version: 0,
            active_snapshot_sha256: sha256_hex(&serde_json::to_vec(&(
                0,
                [("a.parquet", 1, file_hash)],
            ))?),
            manifest_sha256,
        };
        let output_root = format!("file://{}/", dir.path().display());
        let bearer = "c".repeat(64);
        let cap = synthetic::MAX_MANIFEST as u64 + 1 + 2;
        let profile = Profile {
            port: 0,
            bearer_sha256: sha256_hex(bearer.as_bytes()),
            source_directory: dir.path().join("missing-source"),
            manifest_json,
            binding: binding.clone(),
            deadline_at_ms: now_ms() + MAX_WALL_MS,
            max_scan_bytes: cap,
            max_arrow_ipc_bytes: MAX_IPC_BYTES,
            hosted: Some(HostedCount {
                plan: CountPlan::OneWasmScanOneNativeCountReducer,
                planning_read_bytes: 2,
                output_root: output_root.clone(),
                control_bucket: "control".into(),
            }),
        };
        let config = BTreeMap::from([
            ("TABLES", format!("orders={}", binding.table_uri)),
            ("OUTPUT_URI_PREFIX", output_root),
            ("CONTROL_BUCKET", "control".into()),
            ("ENABLE_TEST_LOCAL_STORE", "1".into()),
            ("CONTROL_LOCAL_STORE_ROOT", dir.path().display().to_string()),
            ("LEAF_ENDPOINTS", "http://127.0.0.1:9/leaf".into()),
            ("NATIVE_ENDPOINTS", "http://127.0.0.1:9/native".into()),
            ("LEAF_SHARED_SECRET", "test-secret".into()),
            ("COUNT_DISPATCH_HMAC_KEY", "a".repeat(64)),
            ("PRICING_CONFIG", pricing.display().to_string()),
            ("SPEND_GUARD_CONFIG", guard.display().to_string()),
        ]);
        let manifest =
            synthetic::entries(profile.manifest_json.as_bytes(), &binding.manifest_sha256)?;
        let profile_sha = sha256_hex(&serde_json::to_vec(&profile)?);
        let hosted = HostedAdmission::configure(
            &profile,
            &profile_sha,
            profile.hosted.as_ref().unwrap(),
            &manifest,
            &|key| config.get(key).cloned(),
        )?;
        let state = Arc::new(Ingress {
            used_marker: dir.path().join("unused"),
            profile_sha,
            count_ipc_bytes: encode_count(0)?.len() as u64,
            profile,
            hosted: Some(hosted),
            manifest,
        });
        let send = |cap| {
            let request = Request::builder()
                .method("POST")
                .uri(PATH)
                .header(header::AUTHORIZATION, format!("Bearer {bearer}"))
                .body(axum::body::Body::from(
                    json!({
                        "binding": binding,
                        "sql": SQL,
                        "deadline_at_ms": now_ms() + MAX_WALL_MS,
                        "max_scan_bytes": cap,
                    })
                    .to_string(),
                ))
                .unwrap();
            receive(State(state.clone()), request)
        };
        assert_eq!(
            send(cap - 1).await.unwrap_err(),
            Rejection::ReadLimitExceeded
        );
        assert_eq!(send(cap).await.unwrap_err(), Rejection::SnapshotMismatch);
        assert_eq!(send(cap).await.unwrap_err(), Rejection::ExecutionUsed);
        Ok(())
    }
}
