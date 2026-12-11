//! The scorecard: per-attempt timings and per-workload phase distributions.
use serde::Serialize;

use crate::metrics::Snapshot;

/// One query of the matrix.
#[derive(Debug, Clone, Serialize)]
pub struct RunRecord {
    pub workload: String,
    pub concurrency: u32,
    pub rep: u32,
    pub phase: &'static str,
    pub cache_state: &'static str,
    pub sql_sha256: String,
    pub query_sha256: String,
    pub expected_digest: Option<crate::oracle::Digest>,
    pub actual_digest: Option<crate::oracle::Digest>,
    pub publication_seal: Option<axon_scan_task::v3::ObjectRefV3>,
    pub durable_export_parity: &'static str,
    pub execution_id: String,
    pub status: u16,
    /// `identical`, `mismatch` or `failed: <why>`.
    pub oracle: String,
    /// POST /v1/queries through response body, even for refusal or failure.
    pub query_response_ms: u64,
    pub estimate_ms: u64,
    /// Batch estimate start through this attempt's published response. No value on failure.
    pub estimate_through_publication_ms: Option<u64>,
    /// Query endpoint only (includes server planning, admission and publication).
    pub query_only_ms: Option<u64>,
    pub verification_ms: Option<u64>,
    pub verification_started_after_estimate_ms: Option<u64>,
    pub estimate_through_verified_ms: Option<u64>,
    /// The front door exposes arrival-to-slot time (including planning), not pure queue time.
    pub arrival_to_slot_ms: Option<u64>,
    pub server_error_code: Option<String>,
    pub result_rows: u64,
    pub retries: u64,
    pub http_resends: u64,
    pub peak_accounted_bytes: u64,
    pub peak_pool_bytes: u64,
    pub spill_count: u64,
    pub spilled_bytes: u64,
    pub leaf_invocations: u64,
    pub native_invocations: u64,
    /// This query's share of the batch's measured counters (the batch total / concurrency).
    pub usage: Snapshot,
    /// `measured`, or `unavailable: <why>` when the metrics sample after the batch failed (the
    /// answer is still recorded; its cost is then its worst-case estimate).
    pub usage_status: String,
    pub estimate_usd: f64,
    pub estimate_worst_case_usd: f64,
    /// Priced from measured counters (see `UsageNote`).
    pub measured_usd: f64,
    pub error: Option<String>,
    /// The run's objects were kept (not deleted): anything but a verified publication of this
    /// run's own execution (a transport error, `409` in progress, a failure, a mismatch) is
    /// preserved for reconciliation, as is everything under `--keep-results`.
    pub retained: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Percentiles {
    pub n: usize,
    pub p50_ms: u64,
    pub p95_ms: u64,
    pub p99_ms: u64,
    pub max_ms: u64,
}

/// Nearest-rank percentiles (with few samples, p95 and p99 are the maximum).
pub fn percentiles(mut samples: Vec<u64>) -> Percentiles {
    if samples.is_empty() {
        return Percentiles::default();
    }
    samples.sort_unstable();
    let rank = |p: f64| {
        let k = ((p / 100.0) * samples.len() as f64).ceil() as usize;
        samples[k.clamp(1, samples.len()) - 1]
    };
    Percentiles {
        n: samples.len(),
        p50_ms: rank(50.0),
        p95_ms: rank(95.0),
        p99_ms: rank(99.0),
        max_ms: *samples.last().unwrap(),
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct WorkloadSummary {
    pub id: String,
    pub name: String,
    pub sql: String,
    pub oracle_rows: u64,
    pub runs: usize,
    pub succeeded: usize,
    pub failures: usize,
    pub all_identical: bool,
    pub phases: Vec<PhaseSummary>,
    /// Means per successful query at concurrency 1.
    pub table_bytes_read: u64,
    pub bytes_written: u64,
    pub get_ops: u64,
    pub put_ops: u64,
    pub list_ops: u64,
    pub retries: u64,
    pub peak_accounted_bytes: u64,
    pub peak_pool_bytes: u64,
    pub spilled_bytes: u64,
    pub estimate_usd: f64,
    pub measured_usd_per_success: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct PhaseSummary {
    pub concurrency: u32,
    pub phase: &'static str,
    pub attempted: usize,
    pub verified: usize,
    pub query_only: Percentiles,
    pub estimate_through_publication: Percentiles,
    pub verification: Percentiles,
    pub arrival_to_slot: Percentiles,
}

pub fn summarize(
    id: &str,
    name: &str,
    sql: &str,
    oracle_rows: u64,
    runs: &[RunRecord],
) -> WorkloadSummary {
    let ok: Vec<&RunRecord> = runs.iter().filter(|r| r.oracle == "identical").collect();
    let c1: Vec<&RunRecord> = ok.iter().copied().filter(|r| r.concurrency == 1).collect();
    let mean = |f: &dyn Fn(&RunRecord) -> u64| -> u64 {
        if c1.is_empty() {
            0
        } else {
            c1.iter().map(|r| f(r)).sum::<u64>() / c1.len() as u64
        }
    };
    WorkloadSummary {
        id: id.into(),
        name: name.into(),
        sql: sql.into(),
        oracle_rows,
        runs: runs.len(),
        succeeded: ok.len(),
        failures: runs.len() - ok.len(),
        all_identical: !runs.is_empty() && ok.len() == runs.len(),
        phases: [1, 8]
            .into_iter()
            .flat_map(|concurrency| {
                ["cold_requested", "warm_requested"]
                    .into_iter()
                    .map(move |phase| (concurrency, phase))
            })
            .filter_map(|(concurrency, phase)| {
                let samples: Vec<_> = runs
                    .iter()
                    .filter(|r| r.concurrency == concurrency && r.phase == phase)
                    .collect();
                if samples.is_empty() {
                    return None;
                }
                let verified: Vec<_> = samples.iter().filter(|r| r.oracle == "identical").collect();
                let dist = |f: fn(&RunRecord) -> Option<u64>| {
                    percentiles(verified.iter().filter_map(|r| f(r)).collect())
                };
                Some(PhaseSummary {
                    concurrency,
                    phase,
                    attempted: samples.len(),
                    verified: verified.len(),
                    query_only: dist(|r| r.query_only_ms),
                    estimate_through_publication: dist(|r| r.estimate_through_publication_ms),
                    verification: dist(|r| r.verification_ms),
                    arrival_to_slot: dist(|r| r.arrival_to_slot_ms),
                })
            })
            .collect(),
        table_bytes_read: mean(&|r| r.usage.total().table_bytes_read),
        bytes_written: mean(&|r| r.usage.total().bytes_written),
        get_ops: mean(&|r| r.usage.total().get),
        put_ops: mean(&|r| r.usage.total().put),
        list_ops: mean(&|r| r.usage.total().list),
        retries: runs.iter().map(|r| r.retries).sum(),
        peak_accounted_bytes: runs
            .iter()
            .map(|r| r.peak_accounted_bytes)
            .max()
            .unwrap_or(0),
        peak_pool_bytes: runs.iter().map(|r| r.peak_pool_bytes).max().unwrap_or(0),
        spilled_bytes: runs.iter().map(|r| r.spilled_bytes).max().unwrap_or(0),
        estimate_usd: c1.first().map_or(0.0, |r| r.estimate_usd),
        measured_usd_per_success: if ok.is_empty() {
            0.0
        } else {
            ok.iter().map(|r| r.measured_usd).sum::<f64>() / ok.len() as f64
        },
    }
}

fn mb(bytes: u64) -> String {
    format!("{:.1}", bytes as f64 / 1e6)
}

fn usd(v: f64) -> String {
    if v == 0.0 {
        "0".into()
    } else if v < 0.0001 {
        format!("{v:.2e}")
    } else {
        format!("{v:.5}")
    }
}

/// The human-readable table.
pub fn markdown(label: &str, summaries: &[WorkloadSummary]) -> String {
    let mut out = format!(
        "**{label}** — cold/warm are requested phases, not measured cache states. Times are p50/p95/p99 in ms for verified results only (missing counters remain absent).\n\n"
    );
    out.push_str("| Workload | c | Phase | Query only | Estimate through publication | Verification | Arrival to slot |\n|---|---:|---|---|---|---|---|\n");
    let latency = |p: &Percentiles| {
        if p.n == 0 {
            "—".into()
        } else {
            format!("{} / {} / {} (n={})", p.p50_ms, p.p95_ms, p.p99_ms, p.n)
        }
    };
    for s in summaries {
        for p in &s.phases {
            out.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {} |\n",
                s.id,
                p.concurrency,
                p.phase,
                latency(&p.query_only),
                latency(&p.estimate_through_publication),
                latency(&p.verification),
                latency(&p.arrival_to_slot)
            ));
        }
    }
    out.push_str(
        "\n| Workload | Rows | Oracle | Read MB | Written MB | GET / PUT / LIST | Retries / failures | Peak acct MB | Pool MB | Spill MB | Est. $ | Priced $ |\n|---|---:|---|---:|---:|---|---|---:|---:|---:|---:|---:|\n",
    );
    for s in summaries {
        out.push_str(&format!(
            "| {} {} | {} | {} | {} | {} | {} / {} / {} | {} / {} | {} | {} | {} | {} | {} |\n",
            s.id,
            s.name,
            s.oracle_rows,
            if s.all_identical {
                format!("identical ({}/{})", s.succeeded, s.runs)
            } else {
                format!("**FAIL** ({}/{})", s.succeeded, s.runs)
            },
            mb(s.table_bytes_read),
            mb(s.bytes_written),
            s.get_ops,
            s.put_ops,
            s.list_ops,
            s.retries,
            s.failures,
            mb(s.peak_accounted_bytes),
            mb(s.peak_pool_bytes),
            mb(s.spilled_bytes),
            usd(s.estimate_usd),
            usd(s.measured_usd_per_success),
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_percentiles() {
        let p = percentiles((1..=100).collect());
        assert_eq!((p.p50_ms, p.p95_ms, p.p99_ms, p.max_ms), (50, 95, 99, 100));
        let p = percentiles(vec![30, 10]);
        assert_eq!((p.p50_ms, p.p95_ms, p.p99_ms), (10, 30, 30));
        assert_eq!(percentiles(vec![]).n, 0);
    }

    #[test]
    fn the_table_flags_any_failure() {
        let ok = RunRecord {
            workload: "W1".into(),
            concurrency: 1,
            rep: 0,
            phase: "cold_requested",
            cache_state: "unverified",
            sql_sha256: String::new(),
            query_sha256: String::new(),
            expected_digest: None,
            actual_digest: None,
            publication_seal: None,
            durable_export_parity: "not_measured",
            execution_id: "x".into(),
            status: 200,
            oracle: "identical".into(),
            query_response_ms: 10,
            estimate_ms: 2,
            estimate_through_publication_ms: Some(12),
            query_only_ms: Some(10),
            verification_ms: Some(4),
            verification_started_after_estimate_ms: Some(20),
            estimate_through_verified_ms: Some(24),
            arrival_to_slot_ms: None,
            server_error_code: None,
            result_rows: 3,
            retries: 0,
            http_resends: 0,
            peak_accounted_bytes: 0,
            peak_pool_bytes: 0,
            spill_count: 0,
            spilled_bytes: 0,
            leaf_invocations: 1,
            native_invocations: 1,
            usage: Snapshot::default(),
            usage_status: "measured".into(),
            estimate_usd: 0.001,
            estimate_worst_case_usd: 0.003,
            measured_usd: 0.002,
            error: None,
            retained: false,
        };
        let mut bad = ok.clone();
        bad.oracle = "mismatch".into();
        let good = summarize("W1", "n", "sql", 3, std::slice::from_ref(&ok));
        assert!(good.all_identical && good.phases[0].query_only.p99_ms == 10);
        let failed = summarize("W1", "n", "sql", 3, &[ok, bad]);
        assert_eq!(failed.failures, 1);
        assert_eq!(failed.phases[0].attempted, 2);
        assert_eq!(failed.phases[0].verified, 1);
        assert_eq!(failed.phases[0].query_only.n, 1);
        assert_eq!(failed.phases[0].verification.n, 1);
        assert!(markdown("LOCAL/DRY-RUN", &[good, failed]).contains("**FAIL** (1/2)"));
    }
}
