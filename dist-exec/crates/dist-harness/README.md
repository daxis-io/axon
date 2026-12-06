# axon-dist-harness

`run_query(table_uri, request, options)` plans one pinned scan, executes its tasks with bounded concurrency, and returns the reduced Arrow batch and scan metrics. `run_query_with_store` uses a caller-supplied object store for the coordinator and in-process reader. It can plan, for example, an `s3://tables/t/` URI using a `LocalFileSystem` rooted at a directory containing `t/`.

`HarnessOptions.executor` defaults to `Executor::InProcess`, which runs both placements through the local leaf. With `Executor::Http { leaf_pool, native_pool }`, both pools use `LeafClient` and the same V1/V2 `POST /scan` contract. The physical plan routes `Placement::Leaf` to `leaf_pool` and `Placement::Native` only to `native_pool`. A plan that needs native placement without a native pool returns `HarnessError::MissingNativePool` before sending any scans. Native tasks use the larger of their task limit and `HarnessOptions.native_max_buffered_bytes`, subject to the native executor's server-side cap.

The client retries connection failures and HTTP 503 `busy` within the selected pool, preserving the task's identity and attempt number. After a validated response with an `Io` or `Internal` leaf outcome, the harness retries up to `max_retries` with an incremented attempt number. Other failures end the query. Both executors use the same reducer digest for exactly-once acceptance. Fault injection can fail the first in-process range read or deliver duplicate results, including after a payload has been released.

`Metrics.placement` counts planned leaf and native tasks. `Metrics.endpoints` reports per-query totals by `/scan` URL for successful tasks, resends to the endpoint at either retry layer, storage bytes reported by validated results, and summed request wall time. Time spent waiting for a slot or backing off is excluded from endpoint wall time. Storage reads from requests that never return a validated result are not observable. `Metrics.retries` includes both retry layers.

Version 1 plans reduce in one `GroupReducer`; version 2 plans without partitioning in one `GroupReducerV2`. Partitioned version 2 plans (`ScanRequest.output_partitions`) go through a `PartitionLedger` and a bounded exchange: each task is accounted for exactly once as it is delivered, and each accepted slice is queued for its partition's reducer, which merges it at once. Partition reducers run on at most `HarnessOptions.reducer_concurrency` (default 4) threads (partition `p` on thread `p % threads`), each under `max_groups` and `max_distinct_values` of its own; they finalize independently and are concatenated. Between acceptance and merge a slice is queued, and the queue holds at most `max_queued_slices` (default 64) slices and `max_queued_bytes` (default 64 MiB, in `group_state_bytes` units) bytes; sending waits for room without blocking the executor, so a slow reducer slows acceptance instead of growing memory. A slice larger than the byte bound is admitted only into an otherwise byte-empty queue. Leaf results in flight are bounded by `max_concurrency`. `Metrics` reports the plan's `contract_version`, `partitions` (per partition: input slices and groups, peak groups, distinct values and state bytes), `exchange` (slices and bytes sent, peak queued slices and bytes) and `reducer_groups` for one-reducer plans; `max_reducer_groups()` is the largest state any reducer held.

Keep the native executor behind a trusted Containers Worker or on a private network. Use HTTPS for remote endpoints and keep the scan shared secret out of config files and logs. Scope both runtimes to the intended table prefix and give their stores read-only access. Local filesystem and local R2 modes are for trusted fixtures, not an isolation boundary for production tenants. The coordinator plans against a store containing the same snapshot and objects served by both placements.

### Local HTTP fan-out

With the [Worker toolchain](../scan-leaf-worker/README.md) on `PATH`, run from `dist-exec/`:

```sh
(cd crates/scan-leaf-worker && npm ci)
crates/dist-harness/scripts/e2e-fanout.sh
```

This generates the synthetic qualification table with split deletion vectors, seeds two isolated local R2 stores, and starts two local Wrangler Workers and one loopback native executor. The grouped and eight-partition high-cardinality workloads go to the Workers. The wide projection exceeds the leaf placement threshold and goes to the native pool. All three compare exact results to the in-process executor at the same pinned snapshot and print placement, endpoint, bytes, buffer, retry, and wall metrics. The script shuts down its servers and removes its temporary fixture. It needs no Cloudflare login or deployment.


The oracle tests load the kernel's native `Scan::execute` rows into DataFusion 56. `tests/partitioned_oracle.rs` covers version 2: a generated 131,072-row DV table with 109,911 groups (`GROUP BY k` with `COUNT(*)`, `COUNT(DISTINCT v)`, `SUM(v)`) at `P` = 1, 8 and 64, asserting every partition's peak groups are within 10% of `total / P` and that a 16,384-group per-reducer cap fails unpartitioned but succeeds at `P` = 8 and 64; 50 and 500 tasks that all repeat the same 32 groups through a 4-slice, 8 KiB exchange, asserting the queue never exceeds its bounds and every partition's merged state is identical for both task counts; global and grouped `COUNT(DISTINCT)` over the Delta fixtures (deletion vectors, split files, NULLs, every column type) with retries and duplicate deliveries; 40-digit decimal `AVG` sums (version 1 overflows, version 2 matches DataFusion); and DataFusion 56's decimal `SUM`/`AVG` state types for every precision. `tests/v1_golden.rs` pins version 1 tasks and results to the pre-v2 output. Floating sums and averages depend on reduction order; integer and decimal results are exact. The residual `IN` implementation uses SQL null semantics, while the kernel's own `IN` is null-tolerant; the oracle applies SQL filters to the kernel's unfiltered scan.

The local synthetic qualification creates Parquet files with row groups and deletion vectors, compares grouped and wide scans to that oracle, and reports task count, bytes fetched, peak leaf buffering, and wall time:

```sh
cargo shared run -p axon-dist-harness --example qualify
cargo shared run -p axon-dist-harness --example qualify -- --files 16 --rows 10000 --row-group 1000 --width 1024
cargo shared run -p axon-dist-harness --example qualify -- --files 8 --rows 32768 --row-group 4096 --keys 200000 --partitions 64
```

`--files`, `--rows` (per file), `--row-group`, `--width`, `--keys` (distinct `key` values, default half the rows) and `--partitions` (1–4096, default 8) accept positive integers. Workload 3, `high-cardinality`, runs `GROUP BY key` with `COUNT(*)`, `COUNT(DISTINCT item)` and `SUM(id)` as a version 2 plan with one partition and with `--partitions`, and prints every partition's peak groups and distinct values next to the ideal `total / P`. The default is intentionally small. These local measurements do not qualify remote execution or production performance.

The example places deleted rows in different row groups and uses one row group per task. `peak_task_buffered` is the maximum leaf peak across tasks, including footer buffering; the leaf does not expose a separate data-only buffering metric.

DataFusion 56 differences required by the V1 contract: all NaN group keys are canonicalized together (DataFusion can distinguish NaN bit patterns); MIN/MAX canonicalize negative NaN to positive NaN and order all NaNs greatest; integer SUM overflow is an error rather than wrapping; integer AVG accumulates a checked Int64 sum rather than DataFusion's Float64 accumulation; under version 1, decimal AVG for precision >= 26 uses a bounded Decimal128 leaf sum, while DataFusion accumulates in Decimal256, so a sum beyond 38 digits is an `ArithmeticOverflow`. Version 2 uses DataFusion's `avg` state types and matches it there; decimal overflow stays an error rather than DataFusion's wrapping. `COUNT(DISTINCT)` canonicalizes floats like group keys (`-0.0` equals `0.0`, every NaN is one value), while DataFusion 56 compares float bits.
