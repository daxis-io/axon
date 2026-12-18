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
}

impl IntoResponse for Rejection {
    fn into_response(self) -> Response {
        let status = match self {
            Self::AccessDenied | Self::ScopeMismatch => StatusCode::FORBIDDEN,
            Self::SnapshotMismatch | Self::ExecutionUsed => StatusCode::CONFLICT,
            Self::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            Self::ReadLimitExceeded | Self::OutputLimitExceeded => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnsupportedShape => StatusCode::UNPROCESSABLE_ENTITY,
            Self::ExecutionFailed => StatusCode::BAD_GATEWAY,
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
    let deadline = profile
        .deadline_at_ms
        .min(arrival.saturating_add(MAX_WALL_MS));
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
    if scan_cap == 0 {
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
            tokio::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&state.used_marker)
                .await
                .map_err(|error| match error.kind() {
                    io::ErrorKind::AlreadyExists => Rejection::ExecutionUsed,
                    _ => Rejection::ExecutionFailed,
                })?;
            if now_ms() >= deadline_at_ms {
                return Err(Rejection::DeadlineExceeded);
            }
            execute_count(profile, &state.manifest, deadline_at_ms, scan_cap).await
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
) -> std::result::Result<CountResult, Rejection> {
    let binding = &profile.binding;
    let table_ops = Arc::new(TableOps::default());
    let store = Arc::new(CountingObjectStore::bounded_memory(
        Arc::new(InMemory::new()),
        table_ops.clone(),
        scan_cap,
    ));
    let mut remaining = scan_cap;
    let identity = freeze(
        &profile.source_directory,
        binding.delta_version,
        &binding.active_snapshot_sha256,
        &binding.manifest_sha256,
        store.clone(),
        &mut remaining,
        Some(ScopedBundle {
            manifest,
            meter: &store,
        }),
    )
    .await
    .map_err(|e| {
        if table_ops.read_limit_exceeded.load(Ordering::Relaxed)
            || matches!(e.downcast_ref::<Refusal>(), Some(Refusal("LIMIT_EXCEEDED")))
        {
            Rejection::ReadLimitExceeded
        } else {
            Rejection::SnapshotMismatch
        }
    })?;
    let remaining = scan_cap - table_ops.snapshot().bytes_read;
    if remaining == 0 {
        return Err(Rejection::ReadLimitExceeded);
    }
    let mut servers = tokio::task::JoinSet::new();
    let (door, secret, root, output) = loopback(store, true, table_ops.clone(), &mut servers)
        .await
        .map_err(|_| Rejection::ExecutionFailed)?;
    let left = deadline_at_ms.saturating_sub(now_ms());
    if left == 0 {
        return Err(Rejection::DeadlineExceeded);
    }

    let query = QueryRequestV1 {
        execution_id: binding.execution_id.clone(),
        deadline_ms: left,
        deadline_at_ms: Some(deadline_at_ms),
        expected_fixture_root: None,
        budget: Some(RequestBudgetV1 {
            max_scan_bytes: Some(remaining),
            max_tasks: Some(128),
            max_parts: Some(128),
            max_retries: Some(0),
            ..Default::default()
        }),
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
    if answer.metrics.result_rows != 1
        || answer.metrics.result_parts != 1
        || answer.metrics.result_bytes > 64 * 1024
    {
        return Err(Rejection::OutputLimitExceeded);
    }
    let (batch, _, totals) = axon_dist_harness::read_reduce(output.as_ref(), &seal, &root)
        .await
        .map_err(|_| Rejection::ExecutionFailed)?;
    if totals.rows != answer.metrics.result_rows
        || totals.bytes != answer.metrics.result_bytes
        || totals.parts != answer.metrics.result_parts
    {
        return Err(Rejection::ExecutionFailed);
    }
    Ok(CountResult {
        batch,
        scan_bytes: table_ops.snapshot().bytes_read,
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
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", profile.port)).await?;
    println!("{}", listener.local_addr()?);
    let router = Router::new()
        .route(PATH, post(receive))
        .with_state(Arc::new(Ingress {
            profile,
            used_marker,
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
        file.take(size as u64).read_to_end(&mut bytes)?;
        Ok(bytes)
    })
    .await?
}

#[cfg(not(unix))]
pub(super) async fn read_scoped_object(
    _directory: &std::path::Path,
    _path: &str,
    _size: usize,
) -> Result<Vec<u8>> {
    Err("scoped bundle reads require Unix directory handles".into())
}
