//! The coordinator's HTTP service.
//!
//! `POST /v1/queries` checks, in order: the coordinator credential (`401`, before the method's
//! `405`), the STOP record (`503 stopped` / `stop_unknown`), the body and request (`413`,
//! `400`), the execution id and exact wire request (`409` on conflict or while it runs),
//! the bound on outstanding requests (`503 busy` with `Retry-After` at once, before any actor is
//! spawned), planning capacity (`503 busy`), the plan (`404 unknown_table`, `400`,
//! `422 plan_refused`), the per-execution budget (`422 budget_exceeded`), the global ledger
//! (`429 global_budget_exhausted`), and only then admission (`503 busy` with `Retry-After`).
//! Every wait (planning, admission) is bounded by the queue wait counted **from arrival** and by
//! the deadline. An admitted query runs as its own task (the execution's actor, the local
//! stand-in for its Durable Object): a client that disconnects does not stop it; STOP, its
//! deadline or `POST /v1/queries/{id}/cancel` do, through the commit adapter, and nothing of it
//! is published.
//!
//! **Deadline.** `deadline_at_ms` is fixed once, at arrival, and passed unchanged to the driver:
//! planning, task envelopes and the commit closure all use that instant.
//!
//! **STOP and publication.** Before it creates the execution record the coordinator writes the
//! execution's running marker (`_ops/running/<id>`), and the driver re-reads STOP through the
//! publication gate before its publication CAS. STOP cancels or tombstones every marked execution
//! before acknowledgement, preventing those runs from publishing even after resume
//! (see `axon_object_commit::fence_running`). A run that fails
//! while STOP is set is reported `stopped` only once its record is confirmed closed; an
//! `outcome_unknown` (or a publication) is reported as the driver settled it.
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axon_dist_harness::RunControl;
use axon_object_commit::{OpCounts, StopRecordV1};
use axum::extract::{Path, Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use axum::{Json, Router};
use futures::StreamExt;
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

use crate::admission::Admission;
use crate::api::{
    valid_execution_id, ErrorBodyV1, QueryRequestV1, QueryResponseV1, COORDINATOR_SECRET_HEADER,
    MAX_REQUEST_BYTES,
};
use crate::budget::{
    check, estimate_with_native_resends, Ledger, PricingV1, SpendGuardV1, StartError,
};
use crate::ops::TableOps;
use crate::plan::{plan, Catalog, PlanDefaults, PlanFailure, Planned};
use crate::run::{run, RunContext, RunError};

/// How many finished executions' answers are kept for replay.
const FINISHED_KEEP: usize = 1024;

pub struct FrontDoorConfig {
    pub coordinator_secret: String,
    pub catalog: Catalog,
    pub defaults: PlanDefaults,
    pub pricing: PricingV1,
    pub guard: SpendGuardV1,
    pub run: RunContext,
    pub max_running: usize,
    pub max_queued: usize,
    pub queue_wait: Duration,
    pub retry_after_secs: u64,
    /// Queries planned at once (planning reads metadata before admission).
    pub max_planning: usize,
    /// How often the STOP record is polled for running executions.
    pub stop_poll: Duration,
    /// Counts the coordinator's own table-store operations (planning).
    pub table_ops: Arc<TableOps>,
    /// Counts the coordinator's own output-store operations (commit records, readbacks).
    pub output_ops: Arc<OpCounts>,
    /// Who may set and clear STOP (free text from `--stop-owner`), reported in `/v1/metrics`.
    pub stop_owner: Option<String>,
}

pub struct PrivateExport {
    pub(crate) execution_id: String,
    pub(crate) work_deadline_at_ms: u64,
    pub(crate) work: Arc<axon_leaf_client::SendBudget>,
    pub(crate) cleanup: Arc<dyn axon_object_commit::CommitStore>,
    pub(crate) fence: Arc<axon_leaf_client::SendBudget>,
    pub(crate) stop_requested: std::sync::atomic::AtomicBool,
    pub(crate) stop: tokio::sync::Mutex<PrivateExportStop>,
}

#[derive(Default)]
pub(crate) struct PrivateExportStop {
    work_before_stop: Option<(u64, u64)>,
    confirmed: Option<serde_json::Value>,
}

fn query_deadline_at_ms(query: &QueryRequestV1, received_ms: u64, work_cutoff: Option<u64>) -> u64 {
    received_ms
        .saturating_add(query.deadline_ms)
        .min(query.deadline_at_ms.unwrap_or(u64::MAX))
        .min(work_cutoff.unwrap_or(u64::MAX))
}

fn export_leaf_only(plan: &Planned, shape: &crate::budget::PlanShape) -> bool {
    matches!(plan, Planned::Export { .. })
        && shape.snapshot_versions == [0]
        && shape.run_tasks == 0
        && shape.scans.iter().all(|scan| scan.native_tasks == 0)
}

enum Entry {
    Planning,
    Running(RunControl),
    Finished(StatusCode, serde_json::Value),
}

// Keep the request binding through every state change and evict it with the entry.
// Hash the original bytes: a JSON round trip through the Worker can round a u64.
struct QueryEntry {
    request_sha256: String,
    state: Entry,
}

#[derive(Default)]
struct Counters {
    refused_unauthorized: AtomicU64,
    refused_stopped: AtomicU64,
    refused_budget: AtomicU64,
    refused_global_budget: AtomicU64,
    started: AtomicU64,
    published: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    deadline_exceeded: AtomicU64,
}

/// The front door's state.
pub struct FrontDoor {
    private_export: Option<PrivateExport>,
    config: FrontDoorConfig,
    admission: Admission,
    planning: Semaphore,
    ledger: Ledger,
    executions: Mutex<BTreeMap<String, QueryEntry>>,
    finished: Mutex<VecDeque<String>>,
    counters: Counters,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn body(
    error: &str,
    message: Option<String>,
    detail: Option<serde_json::Value>,
) -> serde_json::Value {
    serde_json::to_value(ErrorBodyV1 {
        error: error.into(),
        message,
        detail,
    })
    .unwrap_or_default()
}

fn reply(status: StatusCode, value: serde_json::Value, retry_after: Option<u64>) -> Response {
    let mut response = (status, Json(value)).into_response();
    if let Some(seconds) = retry_after {
        if let Ok(v) = seconds.max(1).to_string().parse() {
            response.headers_mut().insert(header::RETRY_AFTER, v);
        }
    }
    response
}

fn error(status: StatusCode, code: &str, message: Option<String>) -> Response {
    reply(status, body(code, message, None), None)
}

impl FrontDoor {
    fn native_resends(&self) -> u32 {
        match &self.config.run.executor {
            axon_dist_harness::Executor::Http {
                native_pool: Some(pool),
                ..
            } => pool.max_retries,
            _ => 0,
        }
    }

    pub fn new(config: FrontDoorConfig) -> Arc<Self> {
        Self::with_private_export(config, None)
    }

    pub fn with_private_export(
        config: FrontDoorConfig,
        private_export: Option<PrivateExport>,
    ) -> Arc<Self> {
        Arc::new(Self {
            private_export,
            admission: Admission::new(config.max_running, config.max_queued, config.queue_wait),
            planning: Semaphore::new(config.max_planning.max(1)),
            ledger: Ledger::new(
                config.guard.global.clone(),
                config.run.output.clone(),
                &config.run.authorized,
            ),
            executions: Mutex::new(BTreeMap::new()),
            finished: Mutex::new(VecDeque::new()),
            counters: Counters::default(),
            config,
        })
    }

    fn authenticated(&self, headers: &HeaderMap) -> bool {
        let supplied = headers
            .get(COORDINATOR_SECRET_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let ok = !self.config.coordinator_secret.is_empty()
            && !supplied.is_empty()
            && bool::from(
                self.config
                    .coordinator_secret
                    .as_bytes()
                    .ct_eq(supplied.as_bytes()),
            );
        if !ok {
            self.counters
                .refused_unauthorized
                .fetch_add(1, Ordering::Relaxed);
        }
        ok
    }

    // Only an assertion: planning still resolves aliases through the server's catalog.
    fn fixture_matches(&self, query: &QueryRequestV1) -> bool {
        let Some(root) = &query.expected_fixture_root else {
            return true;
        };
        root.ends_with('/')
            && self.config.catalog.uris().count() == 2
            && ["fact", "dim"].into_iter().all(|table| {
                self.config.catalog.uri(table) == Some(format!("{root}{table}/").as_str())
            })
            && query.query.inputs().iter().all(|input| {
                matches!(input.table.as_str(), "fact" | "dim") && input.snapshot_version.is_some()
            })
    }

    /// The execution's durable state, when its record can be read.
    async fn record(&self, execution_id: &str) -> Option<axon_scan_task::v3::ExecutionStateV3> {
        let root = crate::run::execution_root(&self.config.run.authorized, execution_id).ok()?;
        let key = root.execution_record(execution_id).ok()?;
        let stored = self
            .config
            .run
            .output
            .get(&key.object_key, 1 << 20)
            .await
            .ok()??;
        serde_json::from_slice::<axon_scan_task::v3::ExecutionRecordV3>(&stored.bytes)
            .ok()
            .filter(|record| record.execution_id == execution_id)
            .map(|record| record.state)
    }

    /// The STOP record, read now (fail closed).
    async fn stop_state(&self) -> Result<Option<StopRecordV1>, String> {
        axon_object_commit::read_stop(self.config.run.output.as_ref(), &self.config.run.authorized)
            .await
            .map_err(|e| e.to_string())
    }

    fn stopped_response(&self, record: Result<Option<StopRecordV1>, String>) -> Option<Response> {
        let retry = Some(self.config.retry_after_secs.max(5));
        match record {
            Ok(None) => None,
            Ok(Some(record)) => {
                self.counters
                    .refused_stopped
                    .fetch_add(1, Ordering::Relaxed);
                Some(reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    body(
                        "stopped",
                        Some(record.describe()),
                        Some(serde_json::json!({"stopped_by": record.stopped_by})),
                    ),
                    retry,
                ))
            }
            Err(_) => {
                self.counters
                    .refused_stopped
                    .fetch_add(1, Ordering::Relaxed);
                Some(reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    body(
                        "stop_unknown",
                        Some("the STOP record cannot be read".into()),
                        None,
                    ),
                    retry,
                ))
            }
        }
    }

    /// Cancels every running execution (STOP).
    pub fn cancel_all(&self, reason: &str) -> usize {
        let executions = self.executions.lock().unwrap_or_else(|e| e.into_inner());
        let mut n = 0;
        for entry in executions.values() {
            if let Entry::Running(control) = &entry.state {
                control.cancel(reason);
                n += 1;
            }
        }
        n
    }

    fn finish(&self, id: &str, status: StatusCode, value: serde_json::Value) {
        let mut executions = self.executions.lock().unwrap_or_else(|e| e.into_inner());
        executions.get_mut(id).expect("running query").state = Entry::Finished(status, value);
        let mut finished = self.finished.lock().unwrap_or_else(|e| e.into_inner());
        finished.push_back(id.to_string());
        while finished.len() > FINISHED_KEEP {
            if let Some(old) = finished.pop_front() {
                if matches!(
                    executions.get(&old).map(|e| &e.state),
                    Some(Entry::Finished(..))
                ) {
                    executions.remove(&old);
                }
            }
        }
    }

    fn forget(&self, id: &str) {
        let mut executions = self.executions.lock().unwrap_or_else(|e| e.into_inner());
        if matches!(executions.get(id).map(|e| &e.state), Some(Entry::Planning)) {
            executions.remove(id);
        }
    }

    /// Polls the STOP record and cancels running executions while it is set. Runs forever.
    pub async fn watch_stop(self: Arc<Self>) {
        loop {
            match self.stop_state().await {
                Ok(Some(record)) => {
                    let n = self.cancel_all(&format!("stopped: {}", record.describe()));
                    if n > 0 {
                        eprintln!(
                            "STOP: cancelled {n} running executions ({})",
                            record.describe()
                        );
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    // Fail closed: an unreadable record stops running executions too.
                    let n = self.cancel_all("stopped: the STOP record cannot be read");
                    if n > 0 {
                        eprintln!("STOP record unreadable ({e}): cancelled {n} executions");
                    }
                }
            }
            tokio::time::sleep(self.config.stop_poll).await;
        }
    }

    fn private_export_request(&self, query: &QueryRequestV1) -> bool {
        self.private_export.as_ref().is_none_or(|profile| {
            query.execution_id == profile.execution_id
                && query.expected_fixture_root.is_some()
                && matches!(&query.query, crate::api::QuerySpecV1::Export(export)
                    if export.input.snapshot_version == Some(0)
                        && matches!(export.partitioning, crate::api::PartitioningV1::Single))
                && query.deadline_ms <= 600_000
                && query.deadline_at_ms.is_some()
                && !profile.stop_requested.load(Ordering::Acquire)
        })
    }

    async fn private_export_stop(self: Arc<Self>, headers: HeaderMap) -> Response {
        if !self.authenticated(&headers) {
            return error(StatusCode::UNAUTHORIZED, "unauthorized", None);
        }
        // A disconnected Door delivery must not cancel an in-flight fence. A redelivery
        // joins through the same mutex and receives the cached receipt if it completed.
        match tokio::spawn(async move { self.reconcile_private_export_stop().await }).await {
            Ok(response) => response,
            Err(_) => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "private_export_stop_unconfirmed",
                None,
            ),
        }
    }

    async fn reconcile_private_export_stop(&self) -> Response {
        let Some(profile) = &self.private_export else {
            return error(StatusCode::NOT_FOUND, "not_found", None);
        };
        let mut attempt = profile.stop.lock().await;
        if let Some(receipt) = &attempt.confirmed {
            return reply(StatusCode::OK, receipt.clone(), None);
        }
        profile.stop_requested.store(true, Ordering::Release);
        let work_before_stop = *attempt
            .work_before_stop
            .get_or_insert_with(|| profile.work.close());
        self.cancel_all("stopped: private export launch retired");
        let root = &self.config.run.authorized;
        let store = profile.cleanup.as_ref();
        let fence = async {
            // A prior attempt may have landed STOP or closed an execution without delivering
            // its response. Re-read the record and let the existing fence classify each marker.
            let record = match axon_object_commit::read_stop(store, root).await? {
                Some(record) => record,
                None => {
                    let record = StopRecordV1::new(
                        self.config.stop_owner.clone().unwrap_or_default(),
                        "private export launch retired",
                        now_ms(),
                    );
                    axon_object_commit::set_stop(store, root, &record).await?;
                    record
                }
            };
            let report = axon_object_commit::fence_running(
                store,
                root,
                &axon_object_commit::clock::SystemClock,
                &record.describe(),
            )
            .await?;
            let confirmed = report.is_complete()
                && axon_object_commit::read_stop(store, root).await?.as_ref() == Some(&record);
            Ok::<_, axon_object_commit::StoreError>((confirmed, report))
        };
        // Bound each reconciliation independently of the Worker delivery and process deadlines.
        let outcome = tokio::time::timeout(Duration::from_secs(15), fence).await;
        let (confirmed, report) = match outcome {
            Ok(Ok((confirmed, report))) => (confirmed, serde_json::to_value(report).ok()),
            _ => (false, None),
        };
        let receipt = serde_json::json!({
            "publication_fenced": confirmed,
            "execution_id": profile.execution_id,
            "fence": report,
            "work_remaining_before_stop": work_before_stop,
            "fence_remaining": profile.fence.remaining(),
        });
        if confirmed {
            attempt.confirmed = Some(receipt.clone());
        }
        reply(
            if confirmed {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            receipt,
            None,
        )
    }

    /// `POST /v1/queries` (authenticated by the route).
    async fn query(self: Arc<Self>, headers: HeaderMap, request: Request) -> Response {
        let received = Instant::now();
        let received_ms = now_ms();
        if let Some(stopped) = self.stopped_response(self.stop_state().await) {
            return stopped;
        }
        // The body, bounded.
        if headers
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok())
            .is_some_and(|n| n > MAX_REQUEST_BYTES)
        {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large", None);
        }
        let mut bytes = Vec::new();
        let mut stream = request.into_body().into_data_stream();
        while let Some(chunk) = stream.next().await {
            let Ok(chunk) = chunk else {
                return error(StatusCode::BAD_REQUEST, "invalid_request", None);
            };
            if bytes.len() + chunk.len() > MAX_REQUEST_BYTES {
                return error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large", None);
            }
            bytes.extend_from_slice(&chunk);
        }
        let query: QueryRequestV1 = match serde_json::from_slice(&bytes) {
            Ok(q) => q,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    Some(e.to_string()),
                )
            }
        };
        if !self.private_export_request(&query) {
            return error(StatusCode::CONFLICT, "private_export_request_refused", None);
        }
        if !self.fixture_matches(&query) {
            return error(StatusCode::CONFLICT, "fixture_binding_mismatch", None);
        }
        if !valid_execution_id(&query.execution_id) {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_execution_id",
                Some("1-64 bytes of [A-Za-z0-9_-], not starting with '_'".into()),
            );
        }
        let mut limits = self
            .config
            .guard
            .per_execution
            .lowered_by(query.budget.as_ref());
        if self.private_export.is_some() {
            limits.max_retries = 0;
        }
        let max_deadline_ms = (limits.max_wall_seconds * 1000.0) as u64;
        if query.deadline_ms == 0 {
            return error(StatusCode::BAD_REQUEST, "invalid_deadline", None);
        }
        // The wall cap needs no plan: refuse before planning.
        if query.deadline_ms > max_deadline_ms {
            self.counters.refused_budget.fetch_add(1, Ordering::Relaxed);
            return reply(
                StatusCode::UNPROCESSABLE_ENTITY,
                body(
                    "budget_exceeded",
                    Some(format!(
                        "deadline {} ms is over the {max_deadline_ms} ms wall cap",
                        query.deadline_ms
                    )),
                    Some(serde_json::json!({"refusal": {"dimension": "wall_seconds",
                        "estimated": query.deadline_ms as f64 / 1000.0,
                        "cap": limits.max_wall_seconds}})),
                ),
                None,
            );
        }
        let deadline_at_ms = query_deadline_at_ms(
            &query,
            received_ms,
            self.private_export
                .as_ref()
                .map(|profile| profile.work_deadline_at_ms),
        );
        if deadline_at_ms <= now_ms() {
            return error(StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded", None);
        }
        if self.synthetic_query(&query)
            && (query.deadline_at_ms != Some(deadline_at_ms)
                || query.budget.as_ref() != Some(&crate::budget::RequestBudgetV1::from(&limits)))
        {
            return error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "synthetic_binding_mismatch",
                None,
            );
        }
        let id = query.execution_id.clone();
        let request_sha256 = axon_object_commit::checksum::sha256_hex(&bytes);
        {
            let mut executions = self.executions.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = executions.get(&id) {
                if entry.request_sha256 != request_sha256 {
                    return error(StatusCode::CONFLICT, "execution_conflict", None);
                }
                return match &entry.state {
                    Entry::Finished(status, value) => reply(*status, value.clone(), None),
                    _ => error(
                        StatusCode::CONFLICT,
                        "execution_in_progress",
                        Some(format!("execution {id} is already running")),
                    ),
                };
            }
            executions.insert(
                id.clone(),
                QueryEntry {
                    request_sha256,
                    state: Entry::Planning,
                },
            );
        }
        // Outstanding requests are bounded before any actor is spawned: beyond the running and
        // queued capacity the answer is `503 busy` at once.
        let Some(ticket) = self.admission.arrive(received) else {
            self.forget(&id);
            return reply(
                StatusCode::SERVICE_UNAVAILABLE,
                body(
                    "busy",
                    Some(format!(
                        "{} requests outstanding (the bound is {})",
                        self.admission.outstanding(),
                        self.admission.max_outstanding()
                    )),
                    None,
                ),
                Some(self.config.retry_after_secs),
            );
        };
        // Planning, the budget, admission and the run happen on the execution's actor: a
        // blocking thread of this runtime driving the future (same IO driver and HTTP
        // connection pools). The planner's and drivers' futures are not provably `Send` for
        // every lifetime (a rustc limitation with their stream combinators), so they cannot be
        // `tokio::spawn`ed or awaited in a handler; and an actor runs to its end even if this
        // request goes away (STOP, its deadline or a cancel stop it, through the adapter).
        let door = self.clone();
        let handle = tokio::runtime::Handle::current();
        let actor = tokio::task::spawn_blocking(move || {
            handle.block_on(door.admit_and_run(query, limits, ticket, deadline_at_ms))
        });
        match actor.await {
            Ok(response) => response,
            Err(e) => {
                self.forget(&id);
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "execution_failed",
                    Some(format!("the execution's actor failed: {e}")),
                )
            }
        }
    }

    fn synthetic_query(&self, query: &QueryRequestV1) -> bool {
        matches!(&query.query, crate::api::QuerySpecV1::Aggregate(q) if self.config.catalog
            .uri(&q.input.table).is_some_and(crate::synthetic::is_fixture))
    }

    async fn admit_and_run(
        self: Arc<Self>,
        query: QueryRequestV1,
        limits: crate::budget::BudgetLimitsV1,
        ticket: crate::admission::Ticket,
        deadline_at_ms: u64,
    ) -> Response {
        let id = query.execution_id.clone();
        let received = ticket.arrived();
        let refuse = |response: Response| {
            self.forget(&id);
            response
        };
        // Planning capacity: wait for a planner at most what is left of the queue wait counted
        // from arrival (and never past the deadline), else `503 busy`.
        let wait = ticket.wait_left(deadline_at_ms.saturating_sub(now_ms()));
        let planner_start = std::time::Instant::now();
        let Ok(Ok(_planning)) = tokio::time::timeout(wait, self.planning.acquire()).await else {
            self.admission.refused_busy.fetch_add(1, Ordering::Relaxed);
            return refuse(reply(
                StatusCode::SERVICE_UNAVAILABLE,
                body("busy", Some("planning capacity is full".into()), None),
                Some(self.config.retry_after_secs),
            ));
        };
        let planner_us = planner_start.elapsed().as_micros();
        let root = format!("{}x/{id}/", self.config.run.authorized.url());
        let planned = plan(
            &query.query,
            &id,
            &self.config.catalog,
            &self.config.run.table_store,
            &root,
            &self.config.defaults,
            query.deadline_ms,
        )
        .await;
        drop(_planning);
        let (planned, shape) = match planned {
            Ok(p) => p,
            Err(e) => {
                let (status, code) = match &e {
                    PlanFailure::UnknownTable(_) => (StatusCode::NOT_FOUND, "unknown_table"),
                    PlanFailure::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
                    PlanFailure::Plan(_) => (StatusCode::UNPROCESSABLE_ENTITY, "plan_refused"),
                };
                return refuse(error(status, code, Some(e.to_string())));
            }
        };
        if self.private_export.is_some() && !export_leaf_only(&planned, &shape) {
            return refuse(error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "private_export_placement_refused",
                None,
            ));
        }
        // The budget, before admission.
        let estimate = estimate_with_native_resends(
            &shape,
            &self.config.pricing,
            limits.max_retries,
            query.deadline_ms as f64 / 1000.0,
            self.native_resends(),
        );
        if let Err(refusal) = check(&estimate, &limits) {
            self.counters.refused_budget.fetch_add(1, Ordering::Relaxed);
            return refuse(reply(
                StatusCode::UNPROCESSABLE_ENTITY,
                body(
                    "budget_exceeded",
                    Some(format!(
                        "{} estimated {} over the cap {}",
                        refusal.dimension, refusal.estimated, refusal.cap
                    )),
                    Some(serde_json::json!({"refusal": refusal, "estimate": estimate})),
                ),
                None,
            ));
        }
        // Every reservation attempt has its own random 128-bit operation id, kept across that
        // attempt's compare-and-swap retries (idempotent ledger changes); never derived from
        // the execution id or the clock, so two coordinators can never share a charge.
        let op_id = match crate::budget::new_reservation_id() {
            Ok(op_id) => op_id,
            Err(e) => {
                return refuse(reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    body("ledger_unavailable", Some(e), None),
                    Some(self.config.retry_after_secs),
                ))
            }
        };
        let reservation = match self.ledger.reserve(&op_id, &estimate, now_ms()).await {
            Ok(r) => r,
            Err(crate::budget::LedgerError::Unavailable(message)) => {
                return refuse(reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    body("ledger_unavailable", Some(message), None),
                    Some(self.config.retry_after_secs),
                ));
            }
            Err(crate::budget::LedgerError::Refused(refusal)) => {
                self.counters
                    .refused_global_budget
                    .fetch_add(1, Ordering::Relaxed);
                return refuse(reply(
                    StatusCode::TOO_MANY_REQUESTS,
                    body(
                        "global_budget_exhausted",
                        Some(format!(
                            "{} would reach {} over the cap {}",
                            refusal.dimension, refusal.estimated, refusal.cap
                        )),
                        Some(serde_json::json!({"refusal": refusal})),
                    ),
                    None,
                ));
            }
        };
        // Admission, waiting at most what is left of the queue wait (from arrival) and never
        // past the deadline.
        let wait = ticket.wait_left(deadline_at_ms.saturating_sub(now_ms()));
        let admission_start = std::time::Instant::now();
        let permit = match self.admission.admit(wait).await {
            Ok(permit) => permit,
            Err(_) => {
                drop(ticket);
                let _ = self.ledger.refund(&reservation, now_ms()).await;
                return refuse(reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    body(
                        "busy",
                        Some(format!(
                            "{} executions running, {} queued",
                            self.admission.running(),
                            self.admission.queued()
                        )),
                        None,
                    ),
                    Some(self.config.retry_after_secs),
                ));
            }
        };
        let queued_ms = received.elapsed().as_millis() as u64;
        if std::env::var_os("AXON_LOCAL_SPANS").is_some() {
            eprintln!(
                "SLOT {id} {planner_us} {} {queued_ms}",
                admission_start.elapsed().as_micros()
            );
        }
        // A STOP set while it waited still refuses it.
        if let Some(stopped) = self.stopped_response(self.stop_state().await) {
            drop(permit);
            drop(ticket);
            let _ = self.ledger.refund(&reservation, now_ms()).await;
            return refuse(stopped);
        }
        // The commit protocol refuses commits within its clock-skew allowance of the deadline:
        // an execution started that late could never publish.
        let start_margin_ms = axon_dist_harness::control::commit_skew_ms() + 250;
        let start_before_ms = deadline_at_ms.saturating_sub(start_margin_ms);
        let deadline_response = || {
            self.counters
                .deadline_exceeded
                .fetch_add(1, Ordering::Relaxed);
            reply(
                StatusCode::GATEWAY_TIMEOUT,
                body(
                    "deadline_exceeded",
                    Some(
                        "the deadline leaves no time to commit (it passed, or is within the \
                         protocol's clock-skew allowance)"
                            .into(),
                    ),
                    Some(serde_json::json!({"deadline_at_ms": deadline_at_ms})),
                ),
                None,
            )
        };
        let Some(start_before) = received
            .checked_add(Duration::from_millis(
                query.deadline_ms.saturating_sub(start_margin_ms),
            ))
            .filter(|at| Instant::now() < *at && now_ms() < start_before_ms)
        else {
            drop(permit);
            drop(ticket);
            let _ = self.ledger.refund(&reservation, now_ms()).await;
            return refuse(deadline_response());
        };
        // The running marker, durable before the execution record exists: a STOP's fence then
        // finds this execution (or this execution's publication gate finds the STOP). It is this
        // run's alone (a random owner token): another run's marker for the id is a conflict.
        let owner = match axon_leaf_client::fresh_invocation_id() {
            Ok(token) => token,
            Err(e) => {
                drop(permit);
                drop(ticket);
                let _ = self.ledger.refund(&reservation, now_ms()).await;
                return refuse(reply(
                    StatusCode::SERVICE_UNAVAILABLE,
                    body("control_unavailable", Some(e.to_string()), None),
                    Some(self.config.retry_after_secs),
                ));
            }
        };
        let marker = axon_object_commit::RunningMarkerV1 {
            version: 1,
            execution_id: id.clone(),
            execution_root: match crate::run::execution_root(&self.config.run.authorized, &id) {
                Ok(root) => root.url(),
                Err(e) => {
                    return refuse(error(
                        StatusCode::BAD_REQUEST,
                        "invalid_execution_id",
                        Some(e),
                    ))
                }
            },
            owner: owner.clone(),
            at_ms: now_ms(),
        };
        if let Err(e) = axon_object_commit::mark_running(
            self.config.run.output.as_ref(),
            &self.config.run.authorized,
            &marker,
        )
        .await
        {
            drop(permit);
            drop(ticket);
            let _ = self.ledger.refund(&reservation, now_ms()).await;
            if let axon_object_commit::MarkerError::Conflict(_) = e {
                return refuse(error(
                    StatusCode::CONFLICT,
                    "execution_conflict",
                    Some(format!("{e}")),
                ));
            }
            return refuse(reply(
                StatusCode::SERVICE_UNAVAILABLE,
                body(
                    "control_unavailable",
                    Some(format!("the running marker cannot be written: {e}")),
                    None,
                ),
                Some(self.config.retry_after_secs),
            ));
        }
        // Recheck STOP once the owned marker is listable, before consuming the reservation.
        let ledger_unavailable = |message| {
            reply(
                StatusCode::SERVICE_UNAVAILABLE,
                body("ledger_unavailable", Some(message), None),
                Some(self.config.retry_after_secs),
            )
        };
        let refusal = match self.stopped_response(self.stop_state().await) {
            Some(stopped) => Some((stopped, true)),
            None => match self
                .ledger
                .consume_start(
                    &reservation,
                    start_before_ms,
                    start_before.into(),
                    &axon_object_commit::clock::SystemClock,
                )
                .await
            {
                Ok(()) => None,
                Err(StartError::Deadline) => Some((deadline_response(), true)),
                Err(StartError::Window) => Some((
                    ledger_unavailable("the spend reservation is outside its ledger window".into()),
                    true,
                )),
                Err(StartError::Unavailable(message)) => Some((ledger_unavailable(message), true)),
                Err(StartError::Ambiguous(message)) => Some((
                    ledger_unavailable(format!(
                        "{message}; the write may have committed and the charge was not refunded"
                    )),
                    false,
                )),
            },
        };
        if let Some((response, refund)) = refusal {
            // The driver has not been called, even if the ledger start was ambiguous.
            drop(permit);
            drop(ticket);
            let unmarked = axon_object_commit::unmark_running(
                self.config.run.output.as_ref(),
                &self.config.run.authorized,
                &id,
                &owner,
            )
            .await;
            if !matches!(unmarked, Ok(true)) {
                eprintln!(
                    "start refused for {id}; running marker release unconfirmed: {unmarked:?}"
                );
            }
            if refund {
                let _ = self.ledger.refund(&reservation, now_ms()).await;
            }
            return refuse(response);
        }
        // The publication gate: STOP re-read durably immediately before the publication CAS.
        let gate_door = self.clone();
        let control = RunControl::new().with_publish_gate(Arc::new(move || {
            let door = gate_door.clone();
            Box::pin(async move {
                match door.stop_state().await {
                    Ok(None) => Ok(()),
                    Ok(Some(record)) => Err(format!("stopped: {}", record.describe())),
                    Err(e) => Err(format!("stopped: the STOP record cannot be read ({e})")),
                }
            })
        }));
        self.executions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&id)
            .expect("planning query")
            .state = Entry::Running(control.clone());
        self.counters.started.fetch_add(1, Ordering::Relaxed);
        let door = self.clone();
        let outcome = async move {
            let _permit = permit;
            let _ticket = ticket;
            let before = door.coordinator_ops();
            let outcome = run(
                &door.config.run,
                planned,
                control,
                deadline_at_ms,
                limits.max_retries,
            )
            .await;
            let ops = door.coordinator_ops().since(&before);
            let (status, value) = match outcome {
                Ok((manifest, metrics)) => {
                    door.counters.published.fetch_add(1, Ordering::Relaxed);
                    let synthetic = door.synthetic_query(&query);
                    let response = QueryResponseV1 {
                        execution_id: id.clone(),
                        state: "published".into(),
                        deadline_at_ms,
                        applied_budget: synthetic.then(|| SpendGuardV1 {
                            per_execution: limits,
                            ..door.config.guard.clone()
                        }),
                        applied_stop_owner: synthetic
                            .then(|| door.config.stop_owner.clone())
                            .flatten(),
                        estimate,
                        manifest,
                        metrics,
                        coordinator_ops: ops,
                        queued_ms,
                    };
                    (
                        StatusCode::OK,
                        serde_json::to_value(response).unwrap_or_default(),
                    )
                }
                // The driver's settlement stands: `Cancelled`, `DeadlineExceeded` (closure
                // confirmed by the driver) and `OutcomeUnknown` are reported as returned. Any
                // other failure while STOP is set (an executor refusing with 503 stopped before
                // the watcher cancelled the run) is the STOP's only once the record is confirmed
                // closed.
                Err(e) => match e {
                    RunError::Cancelled(_)
                    | RunError::DeadlineExceeded { .. }
                    | RunError::OutcomeUnknown(_) => door.failure(e),
                    other => match door.stop_state().await {
                        Ok(None) => door.failure(other),
                        stop => {
                            if door
                                .record(&id)
                                .await
                                .is_some_and(|state| state.is_closed())
                            {
                                let why = match stop {
                                    Ok(Some(record)) => record.describe(),
                                    _ => "the STOP record cannot be read".into(),
                                };
                                door.failure(RunError::Cancelled(format!(
                                    "stopped: {why} (the run failed with: {other})"
                                )))
                            } else {
                                door.failure(other)
                            }
                        }
                    },
                },
            };
            // Leave unresolved executions visible to STOP so it can finish fencing them.
            if door
                .record(&id)
                .await
                .is_some_and(|state| state.is_settled())
            {
                let _ = axon_object_commit::unmark_running(
                    door.config.run.output.as_ref(),
                    &door.config.run.authorized,
                    &id,
                    &owner,
                )
                .await;
            }
            door.finish(&id, status, value.clone());
            (status, value)
        }
        .await;
        reply(outcome.0, outcome.1, None)
    }

    /// `POST /v1/estimates`: plans a query (metadata only) and answers its estimate and the
    /// per-execution check, without admitting or running anything. Clients (the scorecard's
    /// spend cap) use it to price a query before sending it.
    async fn estimate_only(self: Arc<Self>, request: Request) -> Response {
        let received_ms = now_ms();
        let Ok(bytes) = axum::body::to_bytes(request.into_body(), MAX_REQUEST_BYTES).await else {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large", None);
        };
        let query: QueryRequestV1 = match serde_json::from_slice(&bytes) {
            Ok(q) => q,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    Some(e.to_string()),
                )
            }
        };
        if !valid_execution_id(&query.execution_id) || query.deadline_ms == 0 {
            return error(StatusCode::BAD_REQUEST, "invalid_request", None);
        }
        if !self.private_export_request(&query) {
            return error(StatusCode::CONFLICT, "private_export_request_refused", None);
        }
        if !self.fixture_matches(&query) {
            return error(StatusCode::CONFLICT, "fixture_binding_mismatch", None);
        }
        let private_deadline = self.private_export.as_ref().map(|profile| {
            query_deadline_at_ms(&query, received_ms, Some(profile.work_deadline_at_ms))
        });
        if private_deadline.is_some_and(|deadline| deadline <= now_ms()) {
            return error(StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded", None);
        }
        let fixture_root = query.expected_fixture_root.clone();
        let Ok(_planning) = self.planning.try_acquire() else {
            return reply(
                StatusCode::SERVICE_UNAVAILABLE,
                body("busy", None, None),
                Some(self.config.retry_after_secs),
            );
        };
        let door = self.clone();
        let handle = tokio::runtime::Handle::current();
        // Planning futures run on a blocking thread, as an execution's actor does.
        let planned = tokio::task::spawn_blocking(move || {
            handle.block_on(async move {
                let root = format!(
                    "{}x/{}/",
                    door.config.run.authorized.url(),
                    query.execution_id
                );
                let mut limits = door
                    .config
                    .guard
                    .per_execution
                    .lowered_by(query.budget.as_ref());
                plan(
                    &query.query,
                    &query.execution_id,
                    &door.config.catalog,
                    &door.config.run.table_store,
                    &root,
                    &door.config.defaults,
                    query.deadline_ms,
                )
                .await
                .and_then(|(planned, shape)| {
                    if door.private_export.is_some() {
                        if !export_leaf_only(&planned, &shape) {
                            return Err(PlanFailure::Invalid(
                                "private export requires a leaf-only snapshot-0 plan".into(),
                            ));
                        }
                        limits.max_retries = 0;
                    }
                    let e = estimate_with_native_resends(
                        &shape,
                        &door.config.pricing,
                        limits.max_retries,
                        query.deadline_ms as f64 / 1000.0,
                        door.native_resends(),
                    );
                    let refusal = check(&e, &limits).err();
                    Ok((e, limits, refusal))
                })
            })
        })
        .await;
        if private_deadline.is_some_and(|deadline| deadline <= now_ms()) {
            return error(StatusCode::GATEWAY_TIMEOUT, "deadline_exceeded", None);
        }
        match planned {
            Ok(Ok((estimate, limits, refusal))) => {
                let mut answer = serde_json::json!({
                    "estimate": estimate,
                    "limits": limits,
                    "within_limits": refusal.is_none(),
                    "refusal": refusal,
                });
                if let Some(root) = fixture_root {
                    answer["fixture_root"] = root.into();
                }
                Json(answer).into_response()
            }
            Ok(Err(e)) => {
                let (status, code) = match &e {
                    PlanFailure::UnknownTable(_) => (StatusCode::NOT_FOUND, "unknown_table"),
                    PlanFailure::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
                    PlanFailure::Plan(_) => (StatusCode::UNPROCESSABLE_ENTITY, "plan_refused"),
                };
                error(status, code, Some(e.to_string()))
            }
            Err(e) => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "estimate_failed",
                Some(e.to_string()),
            ),
        }
    }

    fn coordinator_ops(&self) -> axon_object_commit::OpSnapshot {
        self.config
            .table_ops
            .snapshot()
            .plus(&self.config.output_ops.snapshot())
    }

    fn failure(&self, e: RunError) -> (StatusCode, serde_json::Value) {
        let message = Some(e.to_string());
        match e {
            RunError::Cancelled(reason) if reason.starts_with("stopped") => {
                self.counters.cancelled.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    body("stopped", Some(reason), None),
                )
            }
            RunError::Cancelled(reason) => {
                self.counters.cancelled.fetch_add(1, Ordering::Relaxed);
                (StatusCode::CONFLICT, body("cancelled", Some(reason), None))
            }
            RunError::DeadlineExceeded { deadline_at_ms } => {
                self.counters
                    .deadline_exceeded
                    .fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::GATEWAY_TIMEOUT,
                    body(
                        "deadline_exceeded",
                        message,
                        Some(serde_json::json!({"deadline_at_ms": deadline_at_ms})),
                    ),
                )
            }
            RunError::Conflict(_) => {
                self.counters.failed.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::CONFLICT,
                    body("execution_conflict", message, None),
                )
            }
            RunError::OutcomeUnknown(_) => {
                self.counters.failed.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    body("outcome_unknown", message, None),
                )
            }
            RunError::Task { kind, .. } => {
                self.counters.failed.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    body(
                        "task_failed",
                        message,
                        Some(serde_json::json!({"kind": kind})),
                    ),
                )
            }
            RunError::Plan(_) => {
                self.counters.failed.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    body("plan_refused", message, None),
                )
            }
            RunError::Failed(_) => {
                self.counters.failed.fetch_add(1, Ordering::Relaxed);
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    body("execution_failed", message, None),
                )
            }
        }
    }

    fn status(&self, id: &str) -> Response {
        let executions = self.executions.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = executions.get(id) else {
            return error(StatusCode::NOT_FOUND, "unknown_execution", None);
        };
        let state = match &entry.state {
            Entry::Planning => serde_json::json!({"state": "planning"}),
            Entry::Running(control) => serde_json::json!({
                "state": if control.is_cancelled() { "cancelling" } else { "running" }
            }),
            Entry::Finished(status, value) => {
                serde_json::json!({"state": "finished", "status": status.as_u16(), "answer": value})
            }
        };
        // An authenticated status read can repair a lost submission reply only for the same request.
        (
            [("x-axon-query-sha256", entry.request_sha256.as_str())],
            Json(state),
        )
            .into_response()
    }

    fn cancel(&self, id: &str) -> Response {
        let executions = self.executions.lock().unwrap_or_else(|e| e.into_inner());
        match executions.get(id).map(|e| &e.state) {
            Some(Entry::Running(control)) => {
                control.cancel("cancelled by the client");
                (
                    StatusCode::ACCEPTED,
                    Json(serde_json::json!({"state": "cancelling"})),
                )
                    .into_response()
            }
            Some(_) => error(StatusCode::CONFLICT, "not_running", None),
            None => error(StatusCode::NOT_FOUND, "unknown_execution", None),
        }
    }

    async fn metrics(&self) -> Response {
        let c = &self.counters;
        let stopped = match self.stop_state().await {
            Ok(r) => serde_json::json!(r.is_some()),
            Err(_) => serde_json::json!("unknown"),
        };
        Json(serde_json::json!({
            "running": self.admission.running(),
            "queued": self.admission.queued(),
            "max_running": self.admission.max_running(),
            "max_queued": self.admission.max_queued(),
            "admitted": self.admission.admitted.load(Ordering::Relaxed),
            "admitted_after_queueing": self.admission.admitted_after_queueing.load(Ordering::Relaxed),
            "refused_busy": self.admission.refused_busy.load(Ordering::Relaxed),
            "refused_unauthorized": c.refused_unauthorized.load(Ordering::Relaxed),
            "refused_stopped": c.refused_stopped.load(Ordering::Relaxed),
            "refused_budget": c.refused_budget.load(Ordering::Relaxed),
            "refused_global_budget": c.refused_global_budget.load(Ordering::Relaxed),
            "started": c.started.load(Ordering::Relaxed),
            "published": c.published.load(Ordering::Relaxed),
            "failed": c.failed.load(Ordering::Relaxed),
            "cancelled": c.cancelled.load(Ordering::Relaxed),
            "deadline_exceeded": c.deadline_exceeded.load(Ordering::Relaxed),
            "ledger": match self.ledger.state(now_ms()).await {
                Ok(state) => serde_json::json!(state),
                Err(e) => serde_json::json!({"unavailable": e}),
            },
            "global_caps": self.ledger.caps(),
            "stop_owner": self.config.stop_owner,
            "stopped": stopped,
            "table_ops": self.config.table_ops.snapshot(),
            "output_ops": self.config.output_ops.snapshot(),
        }))
        .into_response()
    }
}

fn method_not_allowed(allow: &'static str) -> Response {
    let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed", None);
    if let Ok(v) = allow.parse() {
        response.headers_mut().insert(header::ALLOW, v);
    }
    response
}

/// The router. Every route but `/healthz` needs the coordinator credential.
pub fn app(door: Arc<FrontDoor>) -> Router {
    let mut router = Router::new();
    if door.private_export.is_some() {
        router = router.route(
            "/v1/private-export/stop",
            axum::routing::post(
                |State(door): State<Arc<FrontDoor>>, headers: HeaderMap| async move {
                    door.private_export_stop(headers).await
                },
            ),
        );
    }
    let router = router
        .route(
            "/healthz",
            any(|State(door): State<Arc<FrontDoor>>, request: Request| async move {
                if request.method() == Method::GET {
                    if door.private_export.is_some() {
                        return "axon-private-export-v1".into_response();
                    }
                    "ok".into_response()
                } else {
                    method_not_allowed("GET")
                }
            }),
        )
        .route(
            "/v1/queries",
            any(
                |State(door): State<Arc<FrontDoor>>, headers: HeaderMap, request: Request| async move {
                    // The credential first: nothing (not even the method) is answered without it.
                    if !door.authenticated(&headers) {
                        return error(StatusCode::UNAUTHORIZED, "unauthorized", None);
                    }
                    if request.method() != Method::POST {
                        return method_not_allowed("POST");
                    }
                    door.query(headers, request).await
                },
            ),
        )
        .route(
            "/v1/estimates",
            any(
                |State(door): State<Arc<FrontDoor>>, headers: HeaderMap, request: Request| async move {
                    if !door.authenticated(&headers) {
                        return error(StatusCode::UNAUTHORIZED, "unauthorized", None);
                    }
                    if request.method() != Method::POST {
                        return method_not_allowed("POST");
                    }
                    door.estimate_only(request).await
                },
            ),
        )
        .route(
            "/v1/queries/{id}",
            any(
                |State(door): State<Arc<FrontDoor>>,
                 Path(id): Path<String>,
                 headers: HeaderMap,
                 request: Request| async move {
                    if !door.authenticated(&headers) {
                        return error(StatusCode::UNAUTHORIZED, "unauthorized", None);
                    }
                    if request.method() != Method::GET {
                        return method_not_allowed("GET");
                    }
                    door.status(&id)
                },
            ),
        )
        .route(
            "/v1/queries/{id}/cancel",
            any(
                |State(door): State<Arc<FrontDoor>>,
                 Path(id): Path<String>,
                 headers: HeaderMap,
                 request: Request| async move {
                    if !door.authenticated(&headers) {
                        return error(StatusCode::UNAUTHORIZED, "unauthorized", None);
                    }
                    if request.method() != Method::POST {
                        return method_not_allowed("POST");
                    }
                    door.cancel(&id)
                },
            ),
        )
        .route(
            "/v1/metrics",
            any(
                |State(door): State<Arc<FrontDoor>>, headers: HeaderMap, request: Request| async move {
                    if !door.authenticated(&headers) {
                        return error(StatusCode::UNAUTHORIZED, "unauthorized", None);
                    }
                    if request.method() != Method::GET {
                        return method_not_allowed("GET");
                    }
                    door.metrics().await
                },
            ),
        )
        .fallback(|| async { error(StatusCode::NOT_FOUND, "not_found", None) })
        .with_state(door.clone());
    if door.private_export.is_some() {
        router.layer(axum::middleware::map_response(
            |response: Response| async move {
                let (parts, body) = response.into_parts();
                match axum::body::to_bytes(body, 1 << 20).await {
                    Ok(bytes) => Response::from_parts(parts, bytes.into()),
                    Err(_) => error(
                        StatusCode::BAD_GATEWAY,
                        "private_export_response_too_large",
                        None,
                    ),
                }
            },
        ))
    } else {
        router
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_export_deadline_is_capped_at_the_launch_work_cutoff() {
        let mut query: QueryRequestV1 = serde_json::from_value(serde_json::json!({
            "execution_id": "w2",
            "deadline_ms": 600_000,
            "query": { "kind": "export", "spec": {
                "input": { "table": "fact", "projection": ["a"], "snapshot_version": 0 },
                "partitioning": { "scheme": "single" }
            } }
        }))
        .unwrap();

        // Ordinary routes still anchor a relative-only request at coordinator receipt.
        assert_eq!(query_deadline_at_ms(&query, 15_000, None), 615_000);
        // A late receipt or a later caller endpoint cannot move publication into the reserve.
        assert_eq!(query_deadline_at_ms(&query, 15_000, Some(610_000)), 610_000);
        query.deadline_at_ms = Some(620_000);
        assert_eq!(query_deadline_at_ms(&query, 15_000, Some(610_000)), 610_000);
        query.deadline_at_ms = Some(608_000);
        assert_eq!(query_deadline_at_ms(&query, 15_000, Some(610_000)), 608_000);
    }
}
