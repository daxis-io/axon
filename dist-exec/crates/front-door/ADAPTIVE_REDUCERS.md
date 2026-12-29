# Choosing one reducer for a small grouped aggregate

A remote reducer adds a native task, a fence, a winner receipt and publication work even if it gets few rows. For small results this overhead can outweigh the benefit of parallel reduction. A single reducer still uses the two durable stages and the same partitioned aggregate contract.

## Request

For `kind: "aggregate"` only, pass an object with the desired fallback width in the `partitions` field. Both `POST /v1/estimates` and `POST /v1/queries` accept this query object.

```json
{
  "kind": "aggregate",
  "spec": {
    "input": {
      "table": "fact",
      "snapshot_version": 0,
      "projection": ["key", "id", "bucket"],
      "predicate": [{"column":"bucket", "op":"lt", "value":8}]
    },
    "group_by": ["key"],
    "aggregates": [
      {"func":"count_star", "alias":"n"},
      {"func":"sum", "column":"id", "alias":"s"}
    ],
    "partitions": {"auto": 4}
  }
}
```

* `"partitions": 4` keeps four reducers for grouped queries. This remains the simplest way to force a given layout.
* `"partitions": {"auto": 4}` requests either one or four. The planner validates every width against 1 through 4096 before planning, including the fallback.
* Global aggregates still use a single reducer. Join, sort, window and export behavior is unchanged.
* Existing numeric JSON needs no migration. In Rust source, use `partitions: 4.into()` or `ReducerPartitionsV1::Auto { auto: 4 }` for an `AggregateQueryV1`. Use `..PlanDefaults::default()` or supply the new planning allowance in full struct literals.

## Decision and limits

The planner considers the physical rows in the selected Parquet row groups of the pinned Delta snapshot. Each input row can contribute at most one partial group and one final group. File skipping is reflected in the selection. Deletion vectors, residual filters, expected key skew and estimated distinct counts earn no reduction in this bound.

All the following conditions must hold to reduce a grouped width above one.

* There is one integer grouping column and one or two aggregates from `COUNT(*)`, integer `COUNT(column)` and integer `SUM(column)`. Column types come from the logical schema. Unknown, variable-width, floating-point and distinct state keep the fallback.
* The scan has 1–65,536 physical rows, at most 128 scan tasks and 128 selected row groups, and at most 16 MiB of projected uncompressed bytes. Zero or missing size evidence keeps the fallback.
* Physical rows fit the task's group cap. The output allowance covers 256 bytes per physical row.
* The native planning allowance covers 16 MiB plus 768 bytes per physical row. The largest supported state costs 160 accounting bytes per group under `scan-reducer::group_state_bytes`. The reducer charges twice that for merging. The screen includes another 256 bytes for serialized state and 192 bytes of margin per row, with fixed space for chunks, control documents, the input ledger and encoding.

This allowance is a conservative planning heuristic. The existing native executor and reducer still enforce actual task limits. No memory is reserved by an estimate. Configure `ADAPTIVE_REDUCER_BYTES` no higher than the smallest eligible native executor's per-slot share (`MAX_BUFFERED_BYTES / MAX_CONCURRENT_SCANS`). A coordinator cannot discover a remote pool's memory sharing from table metadata. The server defaults to the lower of 64 MiB and `NATIVE_MAX_BUFFERED_BYTES`. Set it to zero to disable coalescing for all requests. Changing the value requires restarting with the new deployment settings.

## Consistency and verification

Planning pins the snapshot and chooses a width once. That integer drives the admission task count, the partial scan output partitioning and the physical `ReduceSpec`. The driver plans both stages against the pinned snapshot. Their sinks and reducer tasks enter the existing plan digest. Identical physical plans have identical digests, including an adaptive choice of one and an explicit one. The published manifest records the actual width. Grouped results have no guaranteed row order.

Compare `estimate.native_run_tasks` with `manifest.sealed.num_partitions`. An independent estimate does not reserve a snapshot or resources. Set `input.snapshot_version` on both calls and use the same coordinator configuration for a repeatable comparison. The existing billing model still estimates aggregate byte volume from input size. This change makes the task count reflect the selected width and does not certify an upper bound on billed bytes.

Run these checks from `dist-exec`. The second command needs permission to bind local loopback sockets.

```sh
cargo test --locked -p axon-front-door --lib adaptive_
cargo test --locked -p axon-front-door --test adaptive_reducers
```

For an A/B run compare explicit four, explicit one and adaptive four on identical pinned snapshots and native slot counts. Include a larger input with more than 65,536 selected physical rows and a `COUNT(DISTINCT)` control. Verify the published row multiset against an independent oracle before comparing successful throughput, tail latency, object requests and peak accounted bytes.
