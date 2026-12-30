# Cloudflare Worker scan leaf

`POST /scan` accepts a version-gated `ScanTaskV1` or `ScanTaskV2` JSON body (at most 1 MiB) and returns the leaf's result in the task's version (`LeafResultV1` or `LeafResultV2`). Malformed or empty bodies return HTTP 400 with `{"error":"invalid_task_json"}`. Versions other than 1 and 2 return `unsupported_contract_version`, and empty query or task identities return `invalid_task_identity` (both HTTP 400). Execution errors are carried by the leaf result. `GET /healthz` returns `ok`. Unknown paths return 404; unsupported methods return 405.

Supply the Worker secret `LEAF_SHARED_SECRET` in the `x-leaf-shared-secret` header. Missing or empty secret configuration returns 503; missing, unreadable or incorrect credentials return 401. Configure `TABLE_URI_PREFIX` as an absolute, lower-case `s3://bucket/` or `r2://bucket/` prefix (a bare bucket: no userinfo, port or escapes; it is parsed once per request) and bind the corresponding bucket as `TABLES`. Locations must be canonical URLs (as the leaf resolves them) strictly below the prefix with the same scheme and bucket; object keys are the percent-decoded URL path. A refused location fails the task with an `Io` error naming the contract's reason (another scheme or bucket, outside the prefix, or an invalid location). Only ranged R2 GETs are used.

`MAX_CONCURRENT_SCANS` defaults to 1. Saturation returns 503 `busy` with `Retry-After: 1`. `MAX_BUFFERED_BYTES` defaults to 16777216 and is divided by the concurrency limit before clamping each task's `max_buffered_bytes`. This is a budget for leaf buffers, not a cap on the whole isolate: decoded batches, outputs, WASM, and runtime memory also consume the 128 MiB shared isolate limit. Invalid configuration returns 503. `MAX_SCAN_LEASE_MS` defaults to 120000 (minimum 1000). The task deadline is clamped to the remaining lease. 503 `lease_expired` with `Retry-After: 1` means the lease ran out. It can come before execution begins, or after: work that has not finished 250 ms after the lease ends is not resumed. In the second case a version 3 task's writes may already have landed.

**Optional small Parquet reads.** Set `AXON_SMALL_PARQUET_READS = "1"` only for immutable inputs when reducing GET count is worth transferring unselected columns. The default is the existing ranged reader. For V3 aggregate-state scans, the Worker can satisfy the footer and later column requests from one full-length ranged GET per touched file. The bytes are private to that invocation. The Worker falls back to ordinary ranges before I/O if any of these conditions are unmet.

- One to eight distinct Parquet files are under the authorized prefix. Each has a declared size between one byte and 768 KiB, with at most 5 MiB total. Reserved-count and verified synthetic-object reads retain their existing checks. Deletion-vector tasks use the ordinary path.
- The per-task share of `MAX_BUFFERED_BYTES` can accommodate the task's effective scan budget **plus** the total declared file size and 1.5 MiB for one serialized streaming transfer. A Worker share of 24 MiB leaves sufficient headroom for a 16 MiB scan task. A 16 MiB share for the same task disables staging. The scan and sink budgets remain unchanged.

**Bounded profile.** For a narrower opt-in, set `AXON_SMALL_PARQUET_PROFILE=bounded` on the scan Worker in addition to `AXON_SMALL_PARQUET_READS=1`. Keep the [coordinator flag and rollout order](../front-door/README.md) unchanged. Only enable staging for immutable files whose **entire contents** the task may read. The profile does not grant access or pin an object version. Omitting the profile preserves the original policy. Unknown profile strings disable staging.

The same whole-task eligibility checks apply, including the coordinator's file-count and size limits. Within such a task, the bounded profile stages files of at most 64 KiB on first access. Files above that bound, or that would exceed the task's 128 KiB retained-payload limit, use ordinary ranges. Untouched files spend no cache capacity. The profile requires separate buffer headroom for the smaller of 128 KiB and the eligible payload total, plus twice the largest eligible file for one serialized transfer. Without that headroom every read uses ranges. These bounds cover staging only. They do not include decoder allocations or cap total isolate memory.

A missing, short, oversized or interrupted staged read fails the task without a second GET for that object. The optimization does not share bytes across tasks or retries. A task reading just a subset of row groups can transfer substantially more bytes than an ordinary projected scan. Allow for the full input size of each eligible task when setting spend limits.

`x-axon-export-metrics` preserves `bytes_fetched` as logical bytes requested by the scan engine. The additional `small_parquet_gets`, `small_parquet_hits`, `small_parquet_bytes` and `small_parquet_reserved` fields count attempt-local physical GETs, cache hits, complete payload bytes and headroom reserved for staging. They are zero when staging is disabled. The isolate's `TABLES` counters include partial transfers even on failure.

**Slot lifetime.** A slot is occupied until its request's work has stopped: the work's Rust future, with its body, buffered ranges and partial state, is dropped first and the slot is released second. This holds when the work finishes, fails, or is dropped, and when it has not finished 250 ms after the lease ends (a timer then stops it). Time alone never frees a slot, so a replacement never runs beside the Rust work it replaces.

A disconnected request may still be running, as in local workerd, and then its own timer frees its slot. If the runtime no longer runs it, its slot stays occupied until the first new request to reach admission at least 250 ms after the lease ends. That request drops the abandoned work, which releases the slot. Until then the abandoned request counts against `MAX_CONCURRENT_SCANS`. New requests get 503 `busy` only while every slot is taken. `slots_reclaimed` in `GET /v1/metrics` counts slots taken back this way. If the runtime discards the isolate, its gate and all its slots go with it.

Taking back a slot drops one request's pending I/O from inside another request. Dropping a pending promise or a body reader makes no call that workerd could refuse. Clearing a timer does make one, and local workerd accepts it. `tests/reclaim-io.mjs` checks this in local workerd, with native bindings in one isolate. It delays the first request's timers so that the second request arrives first. It is not evidence about the hosted runtime.

**What an abandoned request keeps.** Its body, buffers and body readers belong to the work, so they are dropped with it. The request's handler is outside the work and outside admission accounting. If the runtime never resumes or drops the handler, the handler keeps its own small state (an emptied slot record, a timer and the callbacks of promises that never settled) until the isolate is discarded. There is no limit on how many such handlers can build up. In a local workerd test that withheld their timers, to simulate handlers that never resume, 160 of them added about 1 MiB of WASM memory in total. Their JavaScript memory was not measured. With ordinary timers, the local runtime finished every handler.

Limits of this guarantee: the gate is per isolate, not global. Stopping work prevents further storage calls but does not abort calls already issued. A pending R2 operation can settle after the slot is reused: a read can briefly hold its response (at most one requested range) in JavaScript memory, and a write can still land. Results returned to the runtime but not yet read by the client are not covered by a slot either.

The [private row stream](STREAM.md) follows the same rule. Admission and request upload use the normal lease, and an upload still stalled 250 ms after it returns 408 `deadline_exceeded`. Once the response is ready, the slot belongs to the scan behind the body until that scan finishes, the body is dropped, or the scan deadline passes; an abandoned stream can be reclaimed 250 ms after that deadline. Each table GET also checks STOP through a service subrequest in the hosted build. Both calls count toward the Worker subrequest limit.

The gate relies on worker-build's default panic recovery to replace a trapped WASM instance and reset its state. Disabling that recovery with `--no-panic-recovery` or a custom shim breaks that assumption; do not use either without another reset mechanism.

`POST /v3/tasks` (contract version 3, internal) runs one `ScanToObjects` task with a Parquet export sink, an aggregate-state exchange sink (stage 1 of remote partitioned reducers) or a row exchange sink (the hash exchange of a distributed join: `axon-row-exchange-v1` Arrow IPC parts). A `RunPartition` task (a `FinalAggregate` reducer, a `HashJoin`, a `HashJoinProbeSplit` or a `BroadcastJoin`) needs native placement and is answered with a typed `UnsupportedFeature` result; the Worker never links DataFusion. A broadcast exchange sink (a broadcast join's build) runs like a row exchange. A row (or broadcast) exchange task is never clamped to the Worker's share (its parts depend only on the task): one over it is refused with a typed `LimitExceeded`. Secret, admission, body limit, lease and buffer clamping are those of `/scan`. Version 1 and 2 bodies are `unsupported_contract_version` there, and version 3 bodies stay `unsupported_contract_version` on `/scan`.

**STOP.** The hosted Worker checks `STOP_STATUS`, a same-account Service binding targeting only
the front door's named `StopStatus` entrypoint. That entrypoint checks one fixed key derived from
the front door's configured `OUTPUT_URI_PREFIX`. Both sides decode path segments once and require a trailing slash. The
bucket token is 3–63 lowercase ASCII letters, digits or hyphens, beginning and ending with a
letter or digit. The S3 URI form also permits nonadjacent periods. The scan Worker sends no key
and accepts only a timely status that names its own canonical configured root. Missing or revoked access, timeouts,
invalid status, or a mismatched root fail closed (`503 stop_unknown` at admission). Confirmed
presence gives `503 stopped`; both refusals set `Retry-After: 5`. The check runs before admission,
again after acquiring a slot, and afresh before each task write (parts, pages, receipt). There is
no hosted `CONTROL` binding, `OUTPUT` fallback or cached running decision. Writes already
dispatched may still land; a status check does not prove provider quiescence.

**Local compatibility and metrics.** Only the `local-stop` build used for loopback Wrangler tests
allows a direct STOP read through local `CONTROL` (or local `OUTPUT` when unsplit) or an explicit
no-output `SCAN_ONLY = "1"`. Do not use this build for hosting. `GET /v1/metrics` (shared secret)
reports isolate admissions, refusals, table ranged GETs, data-store operations, and WASM memory.
The hosted front door's STOP reads are not counted as the scan Worker's R2 operations.

Configure the output separately:
- `OUTPUT_URI_PREFIX`: an `s3://` or `r2://` bucket prefix with the same syntax rules as `TABLE_URI_PREFIX`. It may not share objects with `TABLE_URI_PREFIX`: `s3://` and `r2://` with the same bucket are one store, and decoded segments are compared.
- an R2 binding `OUTPUT` for that bucket. Object keys are the once-decoded paths below the bucket.

After credentials and configuration, the Worker checks STOP, admits the task, checks STOP
again, then reads and validates the body, version and task identity. Both task routes refuse an
unusable configured root (`503 stop_unknown`) or a configured root without its own `OUTPUT`
binding (`503 output_not_configured`) before admission. The local scan-only build refuses valid
version 3 tasks (`503 output_not_configured`) because it has no output.

Every sink root must lie inside `OUTPUT_URI_PREFIX`, with no `_`-prefixed (reserved) segment below it; otherwise the result is `InvalidTask` and nothing is written. `R2CommitStore`:
- maps create-only writes to `put(…, { onlyIf: { etagDoesNotMatch: "*" } })` and compare-and-swap to `onlyIf: { etagMatches }`;
- refuses an object larger than a read's limit from its metadata, without reading the body.

### Dedicated COUNT leaf reservation

The private `CountLeaf` Service entrypoint accepts one single-file synthetic `ScanToObjects` task for
ungrouped `COUNT(*) AS row_count`, with no filter or deletion vector and one
aggregate-state exchange partition. The wrapper passes a per-invocation binding
`COUNT_READ_RESERVATION_V1=<sha256-of-exact-request-body>:<leaf-table-byte-allocation>`
pins the full V3 envelope, including the synthetic manifest in the table root,
the Delta version, file and row groups, execution and plan identity, sink, and
absolute deadline. The named RPC receives that binding from `CountDispatch` after it
authenticates the coordinator and verifies the admission receipt. Grant the `CountLeaf` named
binding only to `CountDispatch`. The dedicated overlay's default fetch refuses every path,
including authenticated calls over a default Service binding. Ordinary clients use the separate
ordinary Worker with `build/index.js` as its entry module.

Before any table GET, the Worker checks that the allocation covers the 16 KiB
manifest allowance plus the full pinned Parquet object size. It then conditionally
creates `_ops/count-read-v1/<execution_id>` below its configured `OUTPUT_URI_PREFIX`
in `OUTPUT`. Only a positive create response allows reads. Conflict, ambiguous
create, expiry and budget refusal return without table GETs. A replacement fence
or invocation uses the same key. The verified synthetic cache debits each R2
range allowance before issuing the GET, including failed or interrupted misses.
Exchange and STOP operations keep their existing limits.

The admission owner must keep one authoritative output bucket and root for the
execution, keep the claim in force while the grant is usable, and treat ambiguous
outcomes as spent. This leaf boundary requires upstream admission to claim the
grant before source capture, verify the active Delta set and exact plan, reserve
coordinator and leaf allocations against the minimum authorized total, and
dispatch once without resends. The hosted coordinator still needs that
admission and routing before this leaf can serve an authorized hosted COUNT.

**Part size.** A part is one known-length `put`. `part_target_bytes` (4 MiB by default) is advisory. The hard per-part ceiling is `min(2 × part_target_bytes, max_bytes, 256 MiB)`, checked on the encoded part before upload; a single row that cannot fit is `LimitExceeded`. The upload's two copies are reserved against the task's buffer budget before it starts: the Rust buffer handed to the binding and the binding's JavaScript copy. The answer is the `TaskResultV3`: the receipt reference, never rows. `x-axon-export-metrics` reports the sink's peak, part sizes and `wasm_memory_bytes`, the WASM linear memory after the task (it only grows, so it is the isolate's high-water mark). In `e2e-fanout.sh`, 4 MiB parts leave it at 15.0–15.6 MiB across runs.

For local testing, install Rust 1.95, wasm32-unknown-unknown, clang for wasm, worker-build 0.9.0, wasm-bindgen-cli 0.2.130, and Node, then run `npm ci` and `scripts/smoke.sh`. On macOS export `CC_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/clang` and `AR_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/llvm-ar`. The smoke test uses wrangler local R2 and needs no Cloudflare account; it runs the existing split-DV fixture generator test and deletes its own temporary data. It also runs global and grouped version 2 `COUNT(DISTINCT)` tasks with 4 output partitions and checks the partitioned results. `release-worker` is a workspace profile because Cargo profiles are workspace-wide.

The build uses `--no-opt` to avoid an additional wasm-opt download and optimization pass in the local smoke; the resulting artifact is checked against the uncompressed size limit. The saved Cloudflare limits list no compressed limit for either plan.

The optional private row-stream route has a separate [wire contract](STREAM.md).
