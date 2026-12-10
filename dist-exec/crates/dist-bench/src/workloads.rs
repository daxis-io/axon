//! The scorecard's workload matrix, each as a front door query and its DataFusion oracle SQL
//! (over `fact` and `dim`, read by Delta Kernel at the pinned version).
use serde_json::{json, Value};

/// How a result is compared with its oracle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compare {
    /// As a multiset of rows.
    Multiset,
    /// Row for row, in order (a total order: every sort ends with a unique key).
    Sequence,
}

#[derive(Debug, Clone)]
pub struct Workload {
    pub id: &'static str,
    pub name: &'static str,
    /// The `query` object of a `QueryRequestV1`.
    pub query: Value,
    pub sql: &'static str,
    pub compare: Compare,
}

fn input(table: &str, projection: &[&str]) -> Value {
    json!({"table": table, "projection": projection})
}

/// W1, W2, W3, W4, J, B, S, O, K, R.
pub fn matrix() -> Vec<Workload> {
    let all = [
        "id", "bucket", "region", "key", "item", "event_ts", "reading", "amount", "label",
        "payload",
    ];
    vec![
        Workload {
            id: "W1",
            name: "grouped scan/filter (remote reducers, P=4)",
            query: json!({"kind": "aggregate", "spec": {
                "input": {"table": "fact", "projection": ["key", "id", "bucket"],
                    "predicate": [{"column": "bucket", "op": "lt", "value": 8}]},
                "group_by": ["key"],
                "aggregates": [{"func": "count_star", "alias": "n"},
                    {"func": "sum", "column": "id", "alias": "s"}],
                "partitions": 4}}),
            sql: "SELECT key, COUNT(*) AS n, SUM(id) AS s FROM fact WHERE bucket < 8 GROUP BY key",
            compare: Compare::Multiset,
        },
        Workload {
            id: "W2",
            name: "wide projection (Parquet export, every column)",
            query: json!({"kind": "export", "spec": {
                "input": input("fact", &all), "partitioning": {"scheme": "single"}}}),
            sql: "SELECT id, bucket, region, key, item, event_ts, reading, amount, label, payload FROM fact",
            compare: Compare::Multiset,
        },
        Workload {
            id: "W3",
            name: "high-cardinality exact distinct (remote reducers, P=8)",
            query: json!({"kind": "aggregate", "spec": {
                // Small scan tasks: each holds the exact distinct set of the ids it reads, and
                // must fit a Worker's 16 MiB share (1 MiB of projected bytes ≈ 65k ids).
                "input": {"table": "fact", "projection": ["key", "id"],
                    "target_task_bytes": 1_048_576},
                "group_by": ["key"],
                "aggregates": [{"func": "count_distinct", "column": "id", "alias": "d"},
                    {"func": "count_star", "alias": "n"}],
                "partitions": 8}}),
            sql: "SELECT key, COUNT(DISTINCT id) AS d, COUNT(*) AS n FROM fact GROUP BY key",
            compare: Compare::Multiset,
        },
        Workload {
            id: "W4",
            name: "partitioned export (hash by key, 8 partitions)",
            query: json!({"kind": "export", "spec": {
                "input": input("fact", &["id", "key", "region", "amount"]),
                "partitioning": {"scheme": "hash", "columns": ["key"], "partitions": 8}}}),
            sql: "SELECT id, key, region, amount FROM fact",
            compare: Compare::Multiset,
        },
        Workload {
            id: "J",
            name: "hash join fact ⋈ fact on id (P=8)",
            query: json!({"kind": "join", "spec": {
                "left": input("fact", &["id", "key", "amount"]),
                "right": input("fact", &["id", "bucket", "label"]),
                "left_keys": ["id"], "right_keys": ["id"], "partitions": 8, "route": "hash",
                "output_names": ["l_id", "l_key", "l_amount", "r_id", "r_bucket", "r_label"]}}),
            sql: "SELECT l.id, l.key, l.amount, r.id, r.bucket, r.label FROM fact l JOIN fact r ON l.id = r.id",
            compare: Compare::Multiset,
        },
        Workload {
            id: "B",
            name: "broadcast join fact ⋈ dim on key",
            query: json!({"kind": "join", "spec": {
                "left": input("fact", &["id", "key"]),
                "right": input("dim", &["key", "kname"]),
                "left_keys": ["key"], "right_keys": ["key"], "partitions": 8, "route": "broadcast",
                "output_names": ["f_id", "f_key", "d_key", "d_kname"]}}),
            sql: "SELECT f.id, f.key, d.key, d.kname FROM fact f JOIN dim d ON f.key = d.key",
            compare: Compare::Multiset,
        },
        Workload {
            id: "S",
            name: "skewed hash join fact(Zipf key) ⋈ dim (P=8, probe splitting)",
            query: json!({"kind": "join", "spec": {
                "left": input("fact", &["id", "key"]),
                "right": input("dim", &["key", "weight"]),
                "left_keys": ["key"], "right_keys": ["key"], "partitions": 8, "route": "hash",
                "output_names": ["f_id", "f_key", "d_key", "d_weight"]}}),
            sql: "SELECT f.id, f.key, d.key, d.weight FROM fact f JOIN dim d ON f.key = d.key",
            compare: Compare::Multiset,
        },
        Workload {
            id: "O",
            name: "ORDER BY amount DESC NULLS LAST, id (4 sorts)",
            query: json!({"kind": "order_by", "spec": {
                "input": input("fact", &["id", "key", "amount"]),
                "order": [{"column": "amount", "descending": true, "nulls_first": false},
                    {"column": "id"}],
                "sort_tasks": 4}}),
            sql: "SELECT id, key, amount FROM fact ORDER BY amount DESC NULLS LAST, id ASC NULLS LAST",
            compare: Compare::Sequence,
        },
        Workload {
            id: "K",
            name: "top-k: ORDER BY amount DESC NULLS LAST, id LIMIT 100",
            query: json!({"kind": "order_by", "spec": {
                "input": input("fact", &["id", "key", "amount"]),
                "order": [{"column": "amount", "descending": true, "nulls_first": false},
                    {"column": "id"}],
                "limit": 100, "sort_tasks": 4}}),
            sql: "SELECT id, key, amount FROM fact ORDER BY amount DESC NULLS LAST, id ASC NULLS LAST LIMIT 100",
            compare: Compare::Sequence,
        },
        Workload {
            id: "R",
            name: "ROW_NUMBER() OVER (PARTITION BY key ORDER BY amount DESC, id), P=8",
            query: json!({"kind": "row_number", "spec": {
                "input": input("fact", &["id", "key", "amount"]),
                "partition_by": ["key"],
                "order": [{"column": "amount", "descending": true, "nulls_first": false}],
                "ties": [{"column": "id"}],
                "partitions": 8}}),
            sql: "SELECT id, key, amount, ROW_NUMBER() OVER (PARTITION BY key ORDER BY amount DESC NULLS LAST, id ASC NULLS LAST) AS row_number FROM fact",
            compare: Compare::Multiset,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_workload_is_a_valid_front_door_query() {
        let matrix = matrix();
        let ids: Vec<_> = matrix.iter().map(|w| w.id).collect();
        assert_eq!(ids, ["W1", "W2", "W3", "W4", "J", "B", "S", "O", "K", "R"]);
        for w in &matrix {
            let request = json!({"execution_id": "x", "deadline_ms": 1000, "query": w.query});
            serde_json::from_value::<axon_front_door::QueryRequestV1>(request)
                .unwrap_or_else(|e| panic!("{}: {e}", w.id));
        }
    }
}
