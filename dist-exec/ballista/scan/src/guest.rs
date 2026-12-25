mod gate;
mod result;
mod result_compaction;
mod store;

use std::collections::BTreeMap;
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType, Schema};
use axon_scan_task::TaskLimitsV2;
use serde::Deserialize;
use tokio::time::Instant;
use uuid::Uuid;

pub(crate) use gate::{Gate, ROW_GROUP_BYTES, ROW_GROUPS, SLICE_BYTES};
pub(crate) const WORKER_CONCURRENCY: usize = 1;
pub(crate) const WORKER_READS: usize = 256;
pub(crate) const WORKER_HEADROOM: u64 = 2 << 20;
pub(crate) use store::GateStore;

use crate::{TableSpec, TrustedQuery, arm_guest_exit, prepare_guest_process};

#[derive(Deserialize)]
#[serde(untagged)]
enum Version {
    Number(u64),
    Decimal(String),
}

impl Version {
    fn parse(self) -> gate::Result<u64> {
        match self {
            Self::Number(value) => Ok(value),
            Self::Decimal(value) if value.bytes().all(|byte| byte.is_ascii_digit()) => {
                value.parse().map_err(|_| "guest_input_invalid")
            }
            _ => Err("guest_input_invalid"),
        }
    }
}

struct Input {
    sql: String,
    tables: BTreeMap<String, Version>,
    credentials: gate::Credentials,
}

impl Input {
    fn parse(env: impl Fn(&str) -> Option<String>) -> gate::Result<Self> {
        let read = |key, max| {
            env(key)
                .filter(|value| !value.trim().is_empty() && value.len() <= max)
                .ok_or("guest_input_invalid")
        };
        if read("BALLISTA_GATE", gate::ADDRESS.len())? != gate::ADDRESS {
            return Err("guest_gate_address");
        }
        let tables: BTreeMap<_, _> = serde_json::from_str(&read("BALLISTA_TABLES", 15_985)?)
            .map_err(|_| "guest_input_invalid")?;
        if !(1..=8).contains(&tables.len())
            || tables
                .keys()
                .any(|name: &String| name.trim().is_empty() || name.len() > 256)
        {
            return Err("guest_input_invalid");
        }
        Ok(Self {
            sql: read("BALLISTA_SQL", 15_988)?,
            tables,
            credentials: gate::Credentials::new(
                gate::Door::Private,
                &read("BALLISTA_JOB", 256)?,
                &read("BALLISTA_ATTEMPT", 256)?,
                &Uuid::new_v4().to_string(),
            )?,
        })
    }

    async fn run(
        self,
        cutoff: Instant,
        initial_deadline: Instant,
        report: &mut gate::ScanReport,
    ) -> gate::Result<()> {
        // Refuse malformed versions before authenticating a bind.
        let pins = self
            .tables
            .into_iter()
            .map(|(name, version)| Ok((name, version.parse()?)))
            .collect::<gate::Result<Vec<_>>>()?;
        let (mut gate, roots) = self.credentials.bind(cutoff.min(initial_deadline)).await?;
        gate.deadline = gate.deadline.min(initial_deadline);
        let gate = Arc::new(gate);
        let outcome = async {
            arm_guest_exit(gate.deadline.into_std()).map_err(|_| "guest_watchdog_failed")?;
            let tables = pins
                .into_iter()
                .map(|(name, snapshot_version)| {
                    let root = roots.get(&name).ok_or("guest_table_not_admitted")?.clone();
                    Ok(TableSpec {
                        name,
                        root,
                        snapshot_version,
                        columns: Vec::new(),
                        limits: TaskLimitsV2 {
                            max_buffered_bytes: ROW_GROUP_BYTES,
                            max_output_bytes: 1 << 30,
                            max_groups: 1024,
                            max_distinct_values: 1024,
                            deadline_ms: 75_000,
                        },
                        target_task_bytes: SLICE_BYTES,
                    })
                })
                .collect::<gate::Result<_>>()?;
            let query = TrustedQuery::start_guest(self.sql, tables, gate.clone())
                .map_err(|_| "guest_query_start")?;
            result::save(query, &gate).await
        }
        .await;
        let outcome = match outcome {
            Ok(summary) => result::publish(&gate, summary).await,
            Err(code) => {
                if code != "guest_gate_conflict"
                    && *gate.stopped.borrow() != Some("guest_gate_conflict")
                {
                    result::fail(&gate).await;
                }
                Err(code)
            }
        };
        *report = gate.scan_report();
        outcome
    }
}

/// Run one admitted query and exit successfully only after publication is confirmed.
pub fn run_guest(scratch: &Path) -> gate::Result<()> {
    let mut report = gate::ScanReport::default();
    let result = run(scratch, &mut report);
    let _ = writeln!(
        io::stdout().lock(),
        "{} {} {} {}",
        report.slices,
        report.sends,
        report.bytes,
        report.millis
    );
    result
}

fn run(scratch: &Path, report: &mut gate::ScanReport) -> gate::Result<()> {
    let start = Instant::now();
    let env = |key: &str| std::env::var(key).ok();
    let remaining = env("BALLISTA_REMAINING_MS")
        .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|ms| (1..=900_000).contains(ms))
        .ok_or("guest_input_invalid")?;
    let initial_deadline = start + Duration::from_millis(remaining);
    arm_guest_exit(initial_deadline.into_std()).map_err(|_| "guest_watchdog_failed")?;
    let input = Input::parse(env)?;
    prepare_guest_process(scratch).map_err(query_failure)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "guest_runtime_failed")?;
    runtime.block_on(input.run(start + Duration::from_secs(5), initial_deadline, report))
}

pub(crate) fn validate_result_schema(schema: &Schema) -> gate::Result<()> {
    if schema
        .flattened_fields()
        .iter()
        .any(|field| matches!(field.data_type(), DataType::Dictionary(..)))
    {
        return Err("guest_result_dictionary_unsupported");
    }
    Ok(())
}

fn query_failure(error: datafusion::common::DataFusionError) -> &'static str {
    use datafusion::common::DataFusionError;

    // Ballista wraps a Flight receive status in Arrow and DataFusion errors.
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
    while let Some(error) = cause {
        if let Some(status) = error.downcast_ref::<tonic::Status>()
            && status.code() == tonic::Code::OutOfRange
            && status
                .message()
                .starts_with("Error, decoded message length too large:")
        {
            return "guest_result_flight_limit";
        }
        cause = error.source();
    }

    if let DataFusionError::Execution(code) = error {
        return match code.as_str() {
            "guest_metadata_limit" => "guest_metadata_limit",
            "guest_log_units" => "guest_log_units",
            "guest_footer_units" => "guest_footer_units",
            "guest_log_object_limit" => "guest_log_object_limit",
            "guest_metadata_range_invalid" => "guest_metadata_range_invalid",
            "guest_metadata_range_required" => "guest_metadata_range_required",
            "guest_gate_protocol" => "guest_gate_protocol",
            "guest_scan_worker_limit" => "guest_scan_worker_limit",
            "guest_scan_stopped" => "guest_scan_stopped",
            "guest_result_limit" => "guest_result_limit",
            "guest_part_limit" => "guest_part_limit",
            "guest_scan_read_limit" => "guest_scan_read_limit",
            "guest_scan_repeated_build" => "guest_scan_repeated_build",
            "guest_stage_planning" => "guest_stage_planning",
            "guest_scratch_invalid" => "guest_scratch_invalid",
            "guest_scratch_memory_backed" => "guest_scratch_memory_backed",
            "guest_scratch_unavailable" => "guest_scratch_unavailable",
            "guest_scratch_not_empty" => "guest_scratch_not_empty",
            "guest_scratch_unsupported_platform" => "guest_scratch_unsupported_platform",
            "guest_scratch_monitor_failed" => "guest_scratch_monitor_failed",
            "host scratch cleanup failed" => "guest_scratch_cleanup",
            "host work directory failed" => "guest_scratch_create",
            "host runtime failed"
            | "host query slot closed"
            | "host work directory must be UTF-8"
            | "guest_query_runtime_failed"
            | "host listener bind failed"
            | "host listener address failed"
            | "host cluster initialization failed"
            | "host scheduler initialization failed"
            | "host scheduler connection failed"
            | "host executor initialization failed" => "guest_host_startup",
            "guest_result_schema_mismatch" => "guest_result_schema_mismatch",
            "guest_result_dictionary_unsupported" => "guest_result_dictionary_unsupported",
            "guest_allocator_invalid" => "guest_allocator_invalid",
            "guest_logging_unavailable" => "guest_logging_unavailable",
            "guest_metadata_refused" => "guest_metadata_refused",
            "guest_metadata_protocol" => "guest_metadata_protocol",
            "guest_metadata_scope" => "guest_metadata_scope",
            "guest_scan_slice_count" => "guest_scan_slice_count",
            "guest_scan_primary_units" => "guest_scan_primary_units",
            "guest_scan_retries_exhausted" => "guest_scan_retries_exhausted",
            "guest_scan_row_group_bytes" => "guest_scan_row_group_bytes",
            "guest_scan_slice_bytes" => "guest_scan_slice_bytes",
            "guest_scan_request_bytes" => "guest_scan_request_bytes",
            "guest_gate_conflict" => "guest_gate_conflict",
            "guest_gate_unavailable" => "guest_gate_unavailable",
            "guest_scratch_limit" => "guest_scratch_limit",
            "guest_scratch_low_space" => "guest_scratch_low_space",
            "query deadline expired" => "guest_query_deadline",
            _ => "guest_query_failed",
        };
    }
    "guest_query_failed"
}

#[cfg(test)]
#[test]
fn guest_reports_host_startup_failures() {
    for message in [
        "host runtime failed",
        "host query slot closed",
        "host work directory must be UTF-8",
        "guest_query_runtime_failed",
        "host listener bind failed",
        "host listener address failed",
        "host cluster initialization failed",
        "host scheduler initialization failed",
        "host scheduler connection failed",
        "host executor initialization failed",
    ] {
        assert_eq!(
            query_failure(crate::host::host_error(message)),
            "guest_host_startup",
            "{message}",
        );
    }
}

#[cfg(test)]
#[test]
fn guest_reports_the_flight_decode_limit() {
    let error = |status| arrow::error::ArrowError::ExternalError(Box::new(status)).into();
    assert_eq!(
        query_failure(error(tonic::Status::out_of_range(
            "Error, decoded message length too large: found 20000000 bytes, the limit is: 16777216 bytes",
        ))),
        "guest_result_flight_limit",
    );
    assert_eq!(
        query_failure(error(tonic::Status::out_of_range("partition index"))),
        "guest_query_failed",
    );
}

#[cfg(test)]
#[test]
fn guest_worker_concurrency_matches_shipped_scan_example() {
    let profile: serde_json::Value = serde_json::from_str(include_str!(
        "../../../ballista-authority/config/wrangler.scan.example.json"
    ))
    .unwrap();
    let settings = &profile["vars"];
    assert_eq!(
        settings["MAX_CONCURRENT_SCANS"]
            .as_str()
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        WORKER_CONCURRENCY
    );
    assert_eq!(
        settings["MAX_BUFFERED_BYTES"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap(),
        WORKER_CONCURRENCY as u64 * ROW_GROUP_BYTES
    );
}
