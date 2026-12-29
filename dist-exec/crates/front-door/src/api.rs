//! The front door's wire contract (`POST /v1/queries`), version 1.
//!
//! A query names tables from the front door's catalog (never a URI), so a client can only read
//! the tables the deployment allowlists. The answer is the **published manifest reference**
//! (the driver's sealed reference: execution, run digest, stage, seal key/size/SHA-256 and what
//! a reader needs to verify it) plus bounded counters and the pre-admission estimate. It never
//! carries rows.
use serde::{Deserialize, Serialize};

use crate::budget::{EstimateV1, RequestBudgetV1};

/// The coordinator credential header: client → front door Worker → execution Durable Object →
/// coordinator. Separate from `x-leaf-shared-secret` (coordinator → executors).
pub const COORDINATOR_SECRET_HEADER: &str = "x-axon-coordinator-secret";
/// The longest accepted request body.
pub const MAX_REQUEST_BYTES: usize = 64 << 10;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRequestV1 {
    /// Client-chosen, unique per query (an identifier: 1–64 bytes of `[A-Za-z0-9_-]`, not
    /// starting with `_`). Retain the exact request bytes for replay. While the coordinator
    /// holds the entry, changed bytes return `409 execution_conflict`. An identical pending
    /// request returns `409 execution_in_progress` and a finished one returns its outcome.
    pub execution_id: String,
    /// Relative deadline in milliseconds. It becomes an absolute instant when the query is
    /// received (queueing and planning count against it) and is propagated to every task.
    pub deadline_ms: u64,
    /// Optional caller deadline in Unix milliseconds, including transit to the coordinator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at_ms: Option<u64>,
    /// Lower per-execution caps (never above the deployment's).
    #[serde(default)]
    pub budget: Option<RequestBudgetV1>,
    /// Optional benchmark assertion against the deployment's existing catalog, never a read URI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_fixture_root: Option<String>,
    pub query: QuerySpecV1,
}

/// One table input: a catalog name, projection and an AND of simple comparisons.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InputV1 {
    pub table: String,
    pub projection: Vec<String>,
    #[serde(default)]
    pub predicate: Vec<ComparisonV1>,
    /// Pin a version; `None` pins the latest at planning (the estimate and the run use the
    /// same version).
    #[serde(default)]
    pub snapshot_version: Option<u64>,
    /// Pack fewer row groups per scan task (projected compressed bytes); only lowers the
    /// deployment's `TARGET_TASK_BYTES`. A high-cardinality exact `COUNT(DISTINCT)` needs small
    /// tasks: a task holds every distinct value it reads.
    #[serde(default)]
    pub target_task_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CmpOpV1 {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// `column op value`; `value` is a JSON integer (long), string, or `{"date32": days_since_epoch}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComparisonV1 {
    pub column: String,
    pub op: CmpOpV1,
    pub value: serde_json::Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggFuncV1 {
    CountStar,
    Count,
    CountDistinct,
    Sum,
    Min,
    Max,
    Avg,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateV1 {
    pub func: AggFuncV1,
    #[serde(default)]
    pub column: Option<String>,
    pub alias: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "scheme", deny_unknown_fields)]
pub enum PartitioningV1 {
    Single,
    Columns {
        columns: Vec<String>,
    },
    Hash {
        columns: Vec<String>,
        partitions: u32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RouteV1 {
    #[default]
    Auto,
    Hash,
    Broadcast,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SortKeyV1 {
    pub column: String,
    #[serde(default)]
    pub descending: bool,
    #[serde(default)]
    pub nulls_first: bool,
}

/// A numeric width always means exactly that width for grouped aggregates.
/// Only `{"auto": P}` permits the planner to coalesce to one reducer. P is the
/// fallback, validated even if the input turns out to be tiny.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum ReducerPartitionsV1 {
    Fixed(u32),
    Auto { auto: u32 },
}

impl From<u32> for ReducerPartitionsV1 {
    fn from(width: u32) -> Self {
        Self::Fixed(width)
    }
}

/// `GROUP BY` aggregate through remote partitioned reducers (workloads W1, W3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateQueryV1 {
    pub input: InputV1,
    pub group_by: Vec<String>,
    pub aggregates: Vec<AggregateV1>,
    pub partitions: ReducerPartitionsV1,
}

/// Manifest-only Parquet export (W2, W4).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportQueryV1 {
    pub input: InputV1,
    pub partitioning: PartitioningV1,
}

/// Inner equijoin (J hash, B broadcast, S skewed hash).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinQueryV1 {
    pub left: InputV1,
    pub right: InputV1,
    pub left_keys: Vec<String>,
    pub right_keys: Vec<String>,
    pub partitions: u32,
    #[serde(default)]
    pub route: RouteV1,
    #[serde(default)]
    pub output_names: Option<Vec<String>>,
}

/// `ORDER BY` and top-k (O, K).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderByQueryV1 {
    pub input: InputV1,
    pub order: Vec<SortKeyV1>,
    #[serde(default)]
    pub limit: Option<u64>,
    #[serde(default)]
    pub offset: u64,
    pub sort_tasks: u32,
}

/// `ROW_NUMBER() OVER (PARTITION BY … ORDER BY …)` (R).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowNumberQueryV1 {
    pub input: InputV1,
    pub partition_by: Vec<String>,
    pub order: Vec<SortKeyV1>,
    pub ties: Vec<SortKeyV1>,
    pub partitions: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "spec")]
pub enum QuerySpecV1 {
    Aggregate(AggregateQueryV1),
    Export(ExportQueryV1),
    Join(JoinQueryV1),
    OrderBy(OrderByQueryV1),
    RowNumber(RowNumberQueryV1),
}

impl QuerySpecV1 {
    pub fn kind(&self) -> &'static str {
        match self {
            QuerySpecV1::Aggregate(_) => "aggregate",
            QuerySpecV1::Export(_) => "export",
            QuerySpecV1::Join(_) => "join",
            QuerySpecV1::OrderBy(_) => "order_by",
            QuerySpecV1::RowNumber(_) => "row_number",
        }
    }

    /// Every table the query reads.
    pub fn inputs(&self) -> Vec<&InputV1> {
        match self {
            QuerySpecV1::Aggregate(q) => vec![&q.input],
            QuerySpecV1::Export(q) => vec![&q.input],
            QuerySpecV1::Join(q) => vec![&q.left, &q.right],
            QuerySpecV1::OrderBy(q) => vec![&q.input],
            QuerySpecV1::RowNumber(q) => vec![&q.input],
        }
    }
}

/// The published result's reference: the driver's sealed reference, verbatim. A reader passes
/// it to the matching `read_*` function of `axon-dist-harness`, which verifies the execution
/// record (`Published` with exactly this seal), the seal, every receipt, page and part.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "sealed")]
pub enum ManifestRefV1 {
    Export(axon_dist_harness::SealedExport),
    Reduce(axon_dist_harness::SealedReduce),
    Join(axon_dist_harness::SealedJoin),
    OrderBy(axon_dist_harness::SealedSort),
    RowNumber(axon_dist_harness::SealedWindow),
}

impl ManifestRefV1 {
    pub fn execution_id(&self) -> &str {
        match self {
            ManifestRefV1::Export(s) => &s.execution_id,
            ManifestRefV1::Reduce(s) => &s.execution_id,
            ManifestRefV1::Join(s) => &s.execution_id,
            ManifestRefV1::OrderBy(s) => &s.execution_id,
            ManifestRefV1::RowNumber(s) => &s.execution_id,
        }
    }

    pub fn output_root(&self) -> &str {
        match self {
            ManifestRefV1::Export(s) => &s.output_root,
            ManifestRefV1::Reduce(s) => &s.output_root,
            ManifestRefV1::Join(s) => &s.output_root,
            ManifestRefV1::OrderBy(s) => &s.output_root,
            ManifestRefV1::RowNumber(s) => &s.output_root,
        }
    }

    /// The published stage's seal.
    pub fn seal(&self) -> &axon_scan_task::v3::ObjectRefV3 {
        match self {
            ManifestRefV1::Export(s) => &s.seal,
            ManifestRefV1::Reduce(s) => &s.seal,
            ManifestRefV1::Join(s) => &s.seal,
            ManifestRefV1::OrderBy(s) => &s.seal,
            ManifestRefV1::RowNumber(s) => &s.seal,
        }
    }
}

/// Counters of one stage (bounded: nothing grows with the data).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageMetricsV1 {
    pub stage: String,
    pub tasks: u64,
    pub leaf_tasks: u64,
    pub native_tasks: u64,
    pub attempts: u64,
    pub retries: u64,
    pub http_resends: u64,
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
    pub peak_task_buffered: u64,
    pub wall_ms: u64,
}

/// What one execution did (bounded counters).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunMetricsV1 {
    pub stages: Vec<StageMetricsV1>,
    /// Largest DataFusion pool peak of any join, sort, merge or window task.
    pub peak_pool_bytes: u64,
    /// Largest accounted buffer peak of any task (scan, reducer, join, sort).
    pub peak_accounted_bytes: u64,
    pub spill_count: u64,
    pub spilled_bytes: u64,
    /// The published result's rows, parts and bytes (from its verified seal).
    pub result_rows: u64,
    pub result_parts: u64,
    pub result_bytes: u64,
    /// Every stage's parts and bytes (exchanges included): what executors wrote.
    pub written_parts: u64,
    pub written_bytes: u64,
    /// Leaf (Worker) invocations, native invocations, and their summed request wall time.
    pub leaf_invocations: u64,
    pub native_invocations: u64,
    pub leaf_task_wall_ms: u64,
    pub native_task_wall_ms: u64,
    pub wall_ms: u64,
}

/// The answer to an accepted, published query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryResponseV1 {
    pub execution_id: String,
    pub state: String,
    pub deadline_at_ms: u64,
    /// Actual coordinator admission limits, reported only for the reserved synthetic fixture.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_budget: Option<crate::budget::SpendGuardV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_stop_owner: Option<String>,
    pub estimate: EstimateV1,
    pub manifest: ManifestRefV1,
    pub metrics: RunMetricsV1,
    /// Coordinator-side object operations of this execution (planning and commit records).
    pub coordinator_ops: axon_object_commit::OpSnapshot,
    /// Milliseconds spent waiting for admission.
    pub queued_ms: u64,
}

/// A refused or failed query: `{"error": code, "message": …}` plus typed details.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ErrorBodyV1 {
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<serde_json::Value>,
}

/// Execution identifiers: 1–64 bytes of `[A-Za-z0-9_-]`, not starting with `_` (reserved for
/// protocol records) — a valid object-key segment and Durable Object name.
pub fn valid_execution_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && !id.starts_with('_')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_round_trip_and_refuse_unknown_fields() {
        let text = r#"{"execution_id":"q-1","deadline_ms":60000,"query":{"kind":"aggregate","spec":{"input":{"table":"fact","projection":["key","id"],"predicate":[{"column":"bucket","op":"lt","value":8}]},"group_by":["key"],"aggregates":[{"func":"count_star","alias":"n"},{"func":"sum","column":"id","alias":"s"}],"partitions":4}}}"#;
        let request: QueryRequestV1 = serde_json::from_str(text).unwrap();
        assert_eq!(request.query.kind(), "aggregate");
        let again: QueryRequestV1 =
            serde_json::from_str(&serde_json::to_string(&request).unwrap()).unwrap();
        assert_eq!(again, request);
        let unknown = text.replace("\"partitions\":4", "\"partitions\":4,\"rows\":1");
        assert!(serde_json::from_str::<QueryRequestV1>(&unknown).is_err());
        let uri = text.replace(
            "\"table\":\"fact\"",
            "\"table\":\"fact\",\"uri\":\"s3://x/\"",
        );
        assert!(serde_json::from_str::<QueryRequestV1>(&uri).is_err());
    }

    #[test]
    fn execution_ids_are_safe_segments() {
        for ok in ["q-1", "bench_W1_c8_3", &"a".repeat(64)] {
            assert!(valid_execution_id(ok), "{ok}");
        }
        for bad in ["", "_control", "a/b", "a.b", "a b", &"a".repeat(65), "é"] {
            assert!(!valid_execution_id(bad), "{bad}");
        }
    }
}
