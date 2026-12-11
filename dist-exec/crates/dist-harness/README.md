# axon-dist-harness

`run_query(table_uri, request, options)` plans one pinned scan, executes its tasks with bounded concurrency, and returns the reduced Arrow batch and scan metrics. `run_query_with_store` uses a caller-supplied object store for the coordinator and in-process reader. It can plan, for example, an `s3://tables/t/` URI using a `LocalFileSystem` rooted at a directory containing `t/`.

`HarnessOptions.executor` defaults to `Executor::InProcess`, which runs both placements through the local leaf. With `Executor::Http { leaf_pool, native_pool }`, both pools use `LeafClient` and the same V1/V2 `POST /scan` contract. The physical plan routes `Placement::Leaf` to `leaf_pool` and `Placement::Native` only to `native_pool`. A plan that needs native placement without a native pool returns `HarnessError::MissingNativePool` before sending any scans. Native tasks use the larger of their task limit and `HarnessOptions.native_max_buffered_bytes`, subject to the native executor's server-side cap.

The client resends on HTTP 503 `busy` or a transport failure before a complete response, within the selected pool and with the same identity and attempt. The harness waits for a slot in the selected pool before starting a client call. This gate is shared across queries using that client. The client's slack-bounded pool wait remains a backstop. A partitioned query whose exchange is full waits for room before it polls its other in-flight tasks again; those calls keep their call slots and dispatch permits in the shared pools while it waits, so a slow reducer in one query also holds capacity that other queries sharing the client could use, and a call's `deadline + slack` timer keeps running while it is not polled. After a validated `Io` or `Internal` leaf outcome, the harness retries up to `max_retries` with an incremented attempt number. Other failures end the query. Both executors use the same reducer digest for exactly-once acceptance. Duplicate-delivery fault injection works in both modes, including after releasing a payload. The first-range-read fault (`fail_first`) is in-process only. HTTP rejects that option with `HarnessError::HttpFailFirst` before planning or dispatching.

For one task, the combined upper bound is `(harness_retries + 1) * (client_retries + 1)` HTTP requests. The corresponding retry wall-time bound is that product times `(deadline + slack)`. It is conservative because one client invocation shares a single `deadline + slack` async timeout across its requests and pool waits. These are per-task dispatch bounds, not a query deadline. There is no query-level deadline yet, and these bounds do not include planning, the harness's own task queue, or reduction.

`Metrics.placement` counts planned leaf and native tasks. `Metrics.endpoints` reports per-query totals by `/scan` URL for successful tasks, resends to the endpoint at either retry layer, storage bytes reported by validated results, and summed request wall time. Time spent waiting for a slot or backing off is excluded from endpoint wall time. Storage reads from requests that never return a validated result are not observable. `Metrics.retries` includes both retry layers.

Version 1 plans reduce in one `GroupReducer`; version 2 plans without partitioning in one `GroupReducerV2`. Partitioned version 2 plans (`ScanRequest.output_partitions`) go through a `PartitionLedger` and a bounded exchange: each task is accounted for exactly once as it is delivered, and each accepted slice is queued for its partition's reducer, which merges it at once. Partition reducers run on at most `HarnessOptions.reducer_concurrency` (default 4) threads (partition `p` on thread `p % threads`), each under `max_groups` and `max_distinct_values` of its own; they finalize independently and are concatenated. Between acceptance and merge a slice is queued, and the queue holds at most `max_queued_slices` (default 64) slices and `max_queued_bytes` (default 64 MiB, in `group_state_bytes` units) bytes; sending waits for room without blocking the executor, so a slow reducer slows acceptance instead of growing memory. A slice larger than the byte bound is admitted only into an otherwise byte-empty queue. Leaf results in flight are bounded by `max_concurrency`. `Metrics` reports the plan's `contract_version`, `partitions` (per partition: input slices and groups, peak groups, distinct values and state bytes), `exchange` (slices and bytes sent, peak queued slices and bytes) and `reducer_groups` for one-reducer plans; `max_reducer_groups()` is the largest state any reducer held.

Keep the native executor behind a trusted Containers Worker or on a private network. Use HTTPS for remote endpoints and keep the scan shared secret out of config files and logs. Scope both runtimes to the intended table prefix and give their stores read-only access. Local filesystem and local R2 modes are for trusted fixtures, not an isolation boundary for production tenants. The coordinator plans against a store containing the same snapshot and objects served by both placements.

### Workload 4: manifest-only Parquet export

`run_export(table_uri, request, ExportSpec, ExportOptions, table_store, output, authorized)` plans the export and runs it.
1. **Before starting.** It checks every sink root (authorized, no reserved segment, no overlap with the table) and the placement prerequisites (a native pool). The coordinator checks the partitioning against the output schema at planning, empty input included. The run commits under its own digest (the plan's, bound to a random per-run owner token), so the execution is provably this run's once a `Running` record with it is read. Another caller's execution under the same id, an identical concurrent run included, is `ExportError::Conflict`, returned without touching it. `deadline_ms` must be in `1..=MAX_EXPORT_DEADLINE_MS`.
2. **Registration.** It registers the execution and stage in the output `CommitStore`.
3. **Tasks.** For each task it grants a fence and dispatches one invocation, in process (`execute_scan_to_objects`) or with `LeafClient::execute_v3` to the pool the task's placement selects. It accepts the receipt.
   - It retries `Io`/`Internal` failures, and transient HTTP failures (no complete answer, the call deadline, a 503), at a new fence (`max_retries`).
   - Permanent client errors (authentication, an invalid answer) are not retried.
   - A known-empty export's single task is completed by the coordinator with an empty receipt.
4. **Seal and publish.** It seals, reads the seal's totals back and verifies them, then publishes. A failed or unacknowledged publish is settled by the creator:
   - a terminal state the protocol's publish itself reports settles it at once (this seal published: success; anything else: definitive failure), with no re-read or cancellation;
   - otherwise it reconciles against the record; the first successful read classifies every terminal state (this seal published: success; any other: definitive failure, no cancellation);
   - only a `Running` or unreadable record is cancelled;
   - a cancellation refused because this seal is published (a late-landing publish) is success;
   - when storage prevents establishing either terminal state, the result is `ExportError::OutcomeUnknown`.

   Nothing runs after a successful publish.

Any failure of an execution this caller owns, before it is published, cancels it, so a failed export publishes nothing. Structured 503s retry at a new fence only for `busy` and `lease_expired`. It returns only a `SealedExport` (execution, plan digest, stage, root, schema fingerprint, seal reference) and an `ExportSummary`:
- accepted winners, parts, rows and bytes, read back from the published seal and verified;
- placement;
- attempts, invocations, HTTP resends (the client's dispatch history), refused, dropped and redelivered counts;
- `coordinator_payload_bytes` and `max_result_bytes`;
- the largest sink peak, part and leaf buffer;
- per-endpoint receipts, sink peaks and WASM memory.

`ExportFaults` injects concurrent duplicate invocations, duplicate deliveries and lost first answers. `native_every` is a test-only placement override. The commit protocol's coordinator is used only through `src/export/commit.rs`. `read_export` verifies, from contract documents and bounded `get` alone, every derived key checked before it is read:
- the execution record is valid, of this execution and plan digest, and `Published` with that seal;
- seal, receipts and pages (size, SHA-256, identity, derived keys, dense sequences, totals with checked arithmetic). Each verified page's parts are visited as the page is read, one page held at a time (`max_entries_held`, `max_page_bytes`);
- every part (size, SHA-256, schema fingerprint, footer rows against the entry, partition values against the columns).

`tests/export_oracle.rs` reads every manifest part back and compares the union as a duplicate-preserving multiset with Kernel `Scan::execute` + DataFusion SQL. Cases:
- plain, split DVs (`multi-rg-dv` with `split_files > 0`), column mapping name and id, the v2-checkpoint table;
- column partitions (including a partition column under column mapping with DVs) and hash partitions (every row's `partition_of` equals its part's partition);
- empty output: a stage with zero parts is sealed and published;
- `max_parts`, `max_bytes` and too many column partitions: typed `LimitExceeded`, the execution `Cancelled`, no seal;
- duplicate invocations, duplicate deliveries and lost answers: exactly one accepted receipt per task, every losing receipt present but invisible, no duplicate rows;
- flat coordinator payload: 32× the rows leave the largest result within 16 bytes, and readback holds one page of metadata;
- three native executors over HTTP writing to one shared store;
- a projection of only the partition column (placeholder parts, duplicate-preserving rows);
- typed partition values compared with types and NULL markers: NULL vs `""`, special characters, binary, decimal(10,3), timestamp UTC, date, int;
- empty table and fully pruned predicate: one known-empty task, sealed and published with zero rows;
- a task over two manifest pages read back with at most 1,024 entries held, and mismatched references rejected;
- hash exports read through `SealedInput::open_published` agree with `read_export`;
- a missing native pool and a reserved output segment fail before the execution starts;
- a 401 is not retried at a new fence, and the execution is cancelled;
- a configuration 503 (`invalid_output_config`) is not retried either;
- a second caller under the same execution id never cancels the first, whether it is running or published;
- an identical concurrent run (same request, spec and options) while the first is live gets `Conflict` and leaves the live execution untouched; the first publishes;
- at the adapter: two runs of the identical plan with the identical deadline get distinct run digests, and only the creator owns and cancels the execution;
- publication settling:
  - a publish that lands late (after the protocol gave up and the record read `Running`) is success;
  - a clean failure is cancelled;
  - an unreachable record is `OutcomeUnknown`;
  - a racing cancellation read once, after which storage fails, is a definitive failure (not `OutcomeUnknown`), with no cancellation attempt;
  - a cancellation that wins after the totals were verified, answered by publish itself as `ExecutionTerminal(Cancelled)` with storage failing right after, is a definitive failure settled from that answer;
- deadlines of 0, `u64::MAX` and over 7 days are refused before anything starts;
- the seal's totals are read before publication (from the store's operation log); the fault targets exactly the adapter's totals read (the first seal read after its creation, not the protocol's own verification during publish), which cancels instead of publishing;
- a partition value that cannot rebuild its column (`Int64(300)` for an `Int8` column) is refused through acceptance, and through readback with a visitor that never decodes;
- invalid partitioning (a float column partition, an unprojected key) fails at planning for populated, empty and fully pruned inputs;
- `open_published` agrees with `read_export` per hash partition, duplicate-preserving.

`examples/qualify.rs` workload 4 prints parts, rows, bytes, peak sink buffer, coordinator payload bytes and wall time for column (`bucket`) and hash (`key`) partitioning. `--export-memory-rows N` adds the part-memory measurement at the 4 MiB and 32 MiB targets.

### Workload 3 over object storage: remote partitioned reducers

`run_reduce(table_uri, request, ReduceSpec, ReduceOptions, table_store, output, authorized)` plans a two-stage aggregation (`ScanCoordinator::plan_reduce`) and runs it through the commit protocol in the `output` store. See the [workspace README](../../README.md#workload-3-over-object-storage-remote-partitioned-reducers) for the contract and codec.
1. **Before starting.** Every sink root is checked (authorized, no reserved segment, no overlap with the table). An HTTP run needs a native pool (reducers are native only); a reducer kill fault is refused over HTTP (`HttpKill`).
2. **Registration.** Through the export's commit adapter: the run commits under its own digest (the plan's bound to a random owner token), so only the run that created the execution record grants fences, cancels or publishes; another run's record under the id, even of the identical plan and deadline, is `Conflict` and is never touched. `deadline_ms` is 1 ms through seven days. Both stages (`partial`, `final`) are registered before any attempt.
3. **Stage 1.** Every scan task runs as a `ScanToObjects` task with an aggregate-state sink on its placement (in process, or `LeafClient::execute_v3` to the pool its placement selects), with at most `max_concurrency` in flight. Receipts are accepted through `axon_scan_leaf::export::ExchangePartInspector`. `Io`/`Internal` and transient HTTP failures retry at a new fence. A snapshot that selects no files gets one known-empty task completed by the coordinator. The stage is then sealed, not published.
4. **Stage 2.** One `RunPartition` `FinalAggregate` reducer per partition (`reducer_concurrency` in flight), always native, each reading only its partition of stage 1's seal. A failed or lost reducer reruns alone at a new fence from the same seal; stage 1 never reruns. The stage is sealed, both seals' totals are read back and verified, and only then is stage 2 published. Publication is settled as for an export: reconciled against the record, else settled by cancelling unless terminal (a cancellation refused because this seal is published is success); if neither outcome can be established the run returns `OutcomeUnknown` with the `SealedReduce`, and nothing more is cancelled. Only `busy` and `lease_expired` 503s, transport failures and the call deadline are retried at a new fence.

Any failure after the start is confirmed and before publication cancels the execution; nothing after a successful publish can fail. The result is only a `SealedReduce` (the execution, plan digest, both stages, the aggregate-state spec, both fingerprints, the partitioning and both seal references) and a bounded `ReduceSummary`: per stage (`partial`, `final_stage`) tasks, placement, attempts, invocations, accepted, refused, dropped, redelivered, failed, retries, HTTP resends, sealed parts/rows/bytes, coordinator payload bytes, the largest result, sink and part peaks and wall time; per reducer its fences, the accepted fence, its endpoint and `ReduceMetrics` (input tasks, parts, bytes and groups, peak groups, distinct values and state bytes, peak buffer, output parts, rows and bytes); stage 1 receipts per endpoint. `read_reduce` reads the published result back through `read_export` (every document and part verified) and decodes it.

`ReduceFaults`: stage 1 by task id (`duplicate_invocation`, `duplicate_delivery`, `lose_first_answer`); stage 2 by partition (`kill_reducer`, in process only: the first attempt writes an output part and dies before its receipt; `lose_first_reducer_answer`; `duplicate_reducer_invocation`; `duplicate_reducer_delivery`). `native_every` is a test-only stage 1 placement override.

`tests/reduce_oracle.rs` compares with Kernel `Scan::execute` + DataFusion 56: 109,911 groups at P = 8 and 64 with faults in both stages (per-reducer groups within 10% of ideal, every output row in its partition, every sealed state merged exactly once); a 16,384-group reducer cap (typed `LimitExceeded` and a cancelled execution at P = 1, identical at P = 8); `COUNT(DISTINCT)` global and grouped over the Delta fixtures (DVs, split files, NULLs, column mapping); decimal `SUM`/`AVG` with Decimal256 states and a typed `SUM` overflow; hot-group skew (exact, or a typed `DistinctLimit` on the hot reducer only with nothing published); a killed and a lost reducer rerun alone at fence 2; empty input; a leaf refusing a reducer; both stages over HTTP executors into one store.

### Workload 5 over object storage: distributed inner hash join

`run_join(left, right, JoinSpec, JoinOptions, output, authorized)` plans a three-stage inner equijoin (`axon_scan_coordinator::plan_join`; each `JoinInput` carries its own table URI, `ScanRequest` and store) and runs it through the commit protocol in the `output` store. See the [workspace README](../../README.md#workload-5-over-object-storage-distributed-inner-hash-join) for the contract, codec and limits.

1. **Before starting.** Planning refuses mismatched, unsupported or unprojected keys (`JoinRunError::Plan(PlanError::JoinKeyMismatch | UnsupportedJoinKey)`) and duplicate output names; every sink root is checked against the authorized root and both tables. An HTTP run needs a native pool (joins are native only); a join kill fault is refused over HTTP (`HttpKill`).
2. **Ownership.** Through the export's commit adapter (as `run_reduce`): the run commits under its own digest (the plan's bound to a random owner token) and starts an attempt only after confirming it created the execution record (another record under the id is `JoinRunError::Conflict`, never touched); all three stages are registered first.
3. **Exchanges.** Every scan task of both inputs runs as a `ScanToObjects` task with a row exchange sink on its placement (at most `max_concurrency` in flight across both inputs). Receipts are accepted through `ExchangePartInspector`, which decodes every row exchange part and checks every row's partition. `Io`/`Internal` and transient HTTP failures retry at a new fence. A side whose snapshot selects no files gets one known-empty task. Both stages are sealed, not published, and their totals read back.
4. **Admission.** A sealed build stage over `P × max_build_bytes` is declined (`JoinRunError::Task { kind: LimitExceeded }`) before any join starts.
5. **Joins.** One `HashJoin` per partition (`join_concurrency` in flight), always native, each reading only its partition of both seals. A failed or lost join reruns alone at a new fence from the same seals; the exchanges never rerun. The stage is sealed, its totals read back and verified, and only then published, outside the cancel path: publication settles its own outcome (a terminal state the publish itself reports settles it at once; otherwise the first successful read of the record classifies every terminal state, this seal published being success and any other terminal state a definitive failure with no cancellation; only `Running` or an unreadable record is settled by cancelling) and is `JoinRunError::OutcomeUnknown` (never cancelled) only if storage prevents establishing either outcome. Only `busy` and `lease_expired` 503s, transport failures and the call deadline are retried at a new fence.

Any failure after the start is confirmed and before publication cancels the execution. The result is only a `SealedJoin` (the execution, plan digest, three stages, the join spec, the output fingerprint and partitioning, three seal references) and a bounded `JoinSummary`: per stage (`left`, `right`, `join_stage`) the `StageSummary` counters, the build side, per join its fences, endpoint and `JoinMetrics` (build and probe parts, bytes and rows, output rows and bytes, pool and buffer peaks), and exchange receipts per endpoint. `read_join` derives the output schema and fingerprint from the caller's join spec (a reference recording another fingerprint is `ReadJoinError::FingerprintMismatch`), then reads the published result back through `read_export` and decodes it.

`JoinFaults`: per exchange side by task id (`ExchangeFaults { duplicate_invocation, duplicate_delivery, lose_first_answer, cross_placement_invocation }`; the last dispatches a second invocation of the attempt on the other placement, so a Worker and the native executor write the same attempt's parts); per join partition `kill_join` (in process only: the first attempt writes an output part and dies before its receipt), `lose_first_join_answer`, `duplicate_join_invocation`, `duplicate_join_delivery`; and `corrupt_left_part` (after sealing, one byte of a left exchange part changes: every join reading it fails `Corrupt`, nothing is published).

`tests/join_commit.rs` covers the shared commit semantics for joins: identical concurrent runs (one owner, the other `Conflict`), another run's record (never fenced or cancelled), a lost publish acknowledgement (settled or `OutcomeUnknown`) and a terminal answer from publish (definitive, without a re-read). `tests/join_oracle.rs` compares with DataFusion 56 SQL over Kernel `Scan::execute` of both inputs (typed schema and duplicate-preserving multisets of typed rows, each row's `arrow-row` encoding): many-to-many keys with NULLs on both sides and different integer widths over DVs on split row groups at P = 1, 8 and 64; faults in both stages; string and two-column keys; the DV, split-row-group and column-mapping fixtures; empty sides and an empty result; typed planning errors; typed failures (corrupt part, pool, admission, output caps) with nothing published; byte-identical exchange retries; Worker refusal; both stages over HTTP executors; NULL and "" string keys and payloads (with the `FingerprintMismatch` refusal); time travel with each side pinned to a historical version; every partition with an empty side under a 1-byte output cap (the empty result).

**Routes and skew (PR 5).** `run_join` plans with `plan_equijoin` and runs the chosen route (`JoinSpec::route` forces one). On the hash route the join stage is registered only after both exchanges are sealed: their per-partition histogram is read from the manifests (`join/skew.rs`, every document reserved before it is read), a hot build partition is a typed `LimitExceeded` before any join starts, and a hot probe partition runs as fenced `HashJoinProbeSplit` sub-tasks (`JoinSummary::{build_loads, probe_loads, hot_probe, probe_splits}`). The broadcast route (`join/broadcast.rs`) registers its `broadcast` and `join` stages, scans and seals the build once, admits its sealed bytes and their replication before any probe task starts (`broadcast_build_bytes`, `broadcast_replicated_bytes`), then runs one native `BroadcastJoin` per probe scan task. `SealedJoin` names its `route` and input seals; `read_join` reads either. New faults: `JoinFaults::broadcast` (build tasks by id), `kill_task` and `lose_first_task_answer` (any join-stage task by id: a partition join, a split sub-task, a broadcast join), `corrupt_build_part`, `corrupt_left_receipt` (the skew histogram must fail `Corrupt`). With no probe task, the coordinator verifies the whole sealed build through the join's own build reader (`axon_join_task::verify_broadcast_build`, under the join's buffer) before the empty result (a corrupt build is `Corrupt`, an unaffordable part `LimitExceeded`). A seal's first read after it is persisted keeps its failure's kind (`Corrupt` for a checksum mismatch); `corrupt_seal` injects one. `tests/broadcast_oracle.rs` runs both routes of the same requests against the oracle (typed `arrow-row` rows; NULL vs "", time travel) and covers the skew controls, admission, caps, output batch sizing and faults; `tests/broadcast_memory.rs` measures a broadcast join task's build read and fused probe scan with a counting allocator.

### Local HTTP fan-out

With the [Worker toolchain](../scan-leaf-worker/README.md) on `PATH`, run from `dist-exec/`:

```sh
(cd crates/scan-leaf-worker && npm ci)
crates/dist-harness/scripts/e2e-fanout.sh
```

The script generates the synthetic qualification table (split deletion vectors) and a high-entropy export table, and seeds them into local R2.

**Topology.** One `wrangler dev --local` session (Wrangler 4.169.1, Miniflare) runs three Workers:
- a test-only router (`scripts/e2e-router.js`) as the primary Worker;
- two leaf Workers, `leaf-0` and `leaf-1`: the same wasm build in separate isolates, reached as `http://127.0.0.1:<port>/leaf-N`.

Two `wrangler dev` sessions never share local storage, so this one session is what lets both leaves bind the same `tables` and `exports` buckets. `exports` has experimental local S3 credentials (`local_dev.experimental_s3_credentials`), so Miniflare also serves it at `/cdn-cgi/local/r2/s3`. Through that endpoint the loopback native executor (`OUTPUT_AWS_ENDPOINT`) and the harness's coordinator reach the same objects the Workers write through their R2 binding.

**Probe.** The coordinator probes the endpoint first:
- create-only and every compare-and-swap with an issued ETag (current, stale, missing, races) are honoured;
- a syntactically invalid `If-Match` is refused with a 500 (`Invalid ETag`), which fails closed and never occurs in the protocol.

**Workloads 1–3.** The grouped and eight-partition high-cardinality workloads go to the Workers. The wide projection exceeds the leaf placement threshold and goes to the native pool. Each compares exact results to the in-process executor at the same pinned snapshot.

**Workload 4.**
- `partitioned-export` exports the qualification table partitioned by `bucket`. Every third task goes to the native executor and the rest to the Workers, with two duplicate invocations, one lost answer and one duplicate delivery. All three executors must write receipts to the shared bucket.
- `export-part-memory` exports the high-entropy table in 4 MiB parts on the Workers and reports WASM memory.

Both read every part back from the shared bucket and compare with Kernel + DataFusion (`oracle=identical`).

**Workload 3R.** `remote-reducers` runs the eight-partition high-cardinality aggregate as two stages through the shared bucket: stage 1 on both Workers and the native executor (every fourth task), stage 2 (eight `FinalAggregate` reducers) on the native executor, with one lost reducer answer (that partition alone reruns) and one duplicate reducer delivery. It reads the published result back, compares with Kernel + DataFusion (`oracle=identical`) and prints per-stage tasks, attempts, parts, bytes, payload and wall time, every reducer's inputs, peak state bytes and output, and stage 1 receipts per endpoint.

**Workload 3J.** `hash-join` joins the qualification table with itself on its scattered `key` (eight partitions, DV files): both exchanges on both Workers and the native executor (every fourth task), the eight `HashJoin` tasks on the native executor, with a duplicate and a lost exchange answer, a duplicate exchange delivery, a lost join answer (that partition alone reruns) and a duplicate join delivery. It reads the published result back, compares the typed schema and typed rows with DataFusion SQL over Kernel + Kernel (`oracle=identical`), runs one leaf-planned exchange attempt on a Worker and, as a second invocation, on the native executor, and compares their parts byte for byte (`wasm-vs-native … identical=true`) and prints per-stage (`left`, `right`, `join`), per-partition (build and probe parts, bytes and rows, pool peak, output) and per-endpoint lines.

**Workloads 3B and 3S** (`examples/join_routes_support`). `3B-broadcast-join` joins the qualification table with a small dimension: the planner broadcasts it (build tasks on both Workers and the native executor), the native executor runs one fused probe scan + join per qualification task, a lost build answer and a lost join answer rerun alone. `3S-skew-hash-join` joins a fact table whose key 42 holds 60% of its rows with the dimension on the hash route (8 partitions): the histogram finds the hot partition, splits its probe side into fenced sub-tasks, and a lost sub-task answer reruns alone. Both print `oracle=identical`, per-stage lines, per-task lines and (3S) the per-partition histogram with split counts.

The script prints placement, endpoint, bytes, buffer, sink, retry and wall metrics. It shuts down its servers and removes its temporary fixture. It needs no Cloudflare login or deployment.


The oracle tests load the kernel's native `Scan::execute` rows into DataFusion 56. `tests/partitioned_oracle.rs` covers version 2: a generated 131,072-row DV table with 109,911 groups (`GROUP BY k` with `COUNT(*)`, `COUNT(DISTINCT v)`, `SUM(v)`) at `P` = 1, 8 and 64, asserting every partition's peak groups are within 10% of `total / P` and that a 16,384-group per-reducer cap fails unpartitioned but succeeds at `P` = 8 and 64; 50 and 500 tasks that all repeat the same 32 groups through a 4-slice, 8 KiB exchange, asserting the queue never exceeds its bounds and every partition's merged state is identical for both task counts; global and grouped `COUNT(DISTINCT)` over the Delta fixtures (deletion vectors, split files, NULLs, every column type) with retries and duplicate deliveries; 40-digit decimal `AVG` sums (version 1 overflows, version 2 matches DataFusion); and DataFusion 56's decimal `SUM`/`AVG` state types for every precision. `tests/v1_golden.rs` pins version 1 tasks and results to the pre-v2 output. Floating sums and averages depend on reduction order; integer and decimal results are exact. The residual `IN` implementation uses SQL null semantics, while the kernel's own `IN` is null-tolerant; the oracle applies SQL filters to the kernel's unfiltered scan.

The kernel differential tests (`tests/kernel_diff_dv.rs`, `tests/kernel_diff_logical.rs`, `tests/kernel_diff_filter.rs`, support in `tests/kernel_diff/`) check Axon's own Delta code against delta-kernel-rs on the same snapshot, plan the table with the coordinator, and run each task through the leaf. Rows are compared as typed `arrow-row` values. They cover:

- each task's deletion-vector mask against kernel's `DvInfo` selection vector, with the masks reassembled per file;
- logical reconstruction against `Scan::execute` (column mapping, every partition type, schema evolution);
- residual filters against kernel's scan plus a DataFusion SQL post-filter.

The workspace README's "Delta semantics: what kernel owns vs what Axon owns and why" maps each Axon-owned piece to its test.

The local synthetic qualification creates Parquet files with row groups and deletion vectors, compares grouped and wide scans to that oracle, and reports task count, bytes fetched, peak leaf buffering, and wall time:

```sh
cargo shared run -p axon-dist-harness --example qualify
cargo shared run -p axon-dist-harness --example qualify -- --files 16 --rows 10000 --row-group 1000 --width 1024
cargo shared run -p axon-dist-harness --example qualify -- --files 8 --rows 32768 --row-group 4096 --keys 200000 --partitions 64
```

`--files`, `--rows` (per file), `--row-group`, `--width`, `--keys` (distinct `key` values, default half the rows) and `--partitions` (1–4096, default 8) accept positive integers. Workload 3, `high-cardinality`, runs `GROUP BY key` with `COUNT(*)`, `COUNT(DISTINCT item)` and `SUM(id)` as a version 2 plan with one partition and with `--partitions`, and prints every partition's peak groups and distinct values next to the ideal `total / P`. The default is intentionally small. These local measurements do not qualify remote execution or production performance.

The example places deleted rows in different row groups and uses one row group per task. `peak_task_buffered` is the maximum leaf peak across tasks, including footer buffering; the leaf does not expose a separate data-only buffering metric.

DataFusion 56 differences required by the V1 contract: all NaN group keys are canonicalized together (DataFusion can distinguish NaN bit patterns); MIN/MAX canonicalize negative NaN to positive NaN and order all NaNs greatest; integer SUM overflow is an error rather than wrapping; integer AVG accumulates a checked Int64 sum rather than DataFusion's Float64 accumulation; under version 1, decimal AVG for precision >= 26 uses a bounded Decimal128 leaf sum, while DataFusion accumulates in Decimal256, so a sum beyond 38 digits is an `ArithmeticOverflow`. Version 2 uses DataFusion's `avg` state types and matches it there; decimal overflow stays an error rather than DataFusion's wrapping. `COUNT(DISTINCT)` canonicalizes floats like group keys (`-0.0` equals `0.0`, every NaN is one value), while DataFusion 56 compares float bits.
