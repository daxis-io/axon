# Native scan executor

The binary serves `GET /healthz` and the Worker-compatible `POST /scan` for both V1 and V2, replying in the task’s version. It requires `LEAF_SHARED_SECRET` and `TABLE_URI_PREFIX`, an absolute `file:///.../`, `s3://bucket/.../`, or `r2://bucket/.../` root. A bucket or filesystem root requires explicit `ALLOW_ROOT_PREFIX=1`. The process must have read access to the configured root. S3 credentials, region, and endpoint come from standard `AWS_*` variables supported by `object_store` (for R2 set `AWS_ENDPOINT`, `AWS_REGION=auto`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`). `ENABLE_TEST_LOCAL_STORE=1` enables `LOCAL_STORE_ROOT` to map an S3 bucket to local files for offline smoke tests. S3 requires `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`; set `ALLOW_AWS_METADATA_CREDENTIALS=1` explicitly to allow the SDK credential chain instead.

`POST /v3/tasks` (contract version 3, internal) runs one task with the same secret, admission, body, timeout and buffer rules as `/scan`: a `ScanToObjects` scan (Parquet export, or the aggregate-state exchange of remote partitioned reducers), a `RunPartition` `FinalAggregate` reducer (`axon-reduce-task`) or a `RunPartition` `HashJoin` (`axon-join-task`, DataFusion 56), which read their sealed inputs from and write their result parts to the output store, with the absolute deadline cut to the request's lease. A row exchange scan is never shrunk to the per-scan share (its parts depend only on the task): one over the share is refused with a typed `LimitExceeded`. A reducer's buffer is capped at the per-scan share of `MAX_BUFFERED_BYTES`; a join's (`HashJoin`, `HashJoinProbeSplit` or `BroadcastJoin`) output-path buffer at a quarter of that share and its DataFusion memory pool at the rest; a `BroadcastJoin` also scans its probe table through the scoped table reader, its probe scan capped at a quarter of the share (taken from the pool's). A broadcast exchange scan, like a row exchange, is never shrunk. It answers with the `TaskResultV3` (receipt reference only) and an `x-axon-export-metrics` header (sink metrics, or the reducer's inputs, peak state and output). It needs `OUTPUT_URI_PREFIX`, the authorized output root: `file:///…/`, `s3://bucket/…/` or `r2://bucket/…/`. That root must not share objects with `TABLE_URI_PREFIX`: `s3://` and `r2://` name the same bucket, and decoded segments are compared. A bucket root needs `ALLOW_OUTPUT_ROOT_PREFIX=1`.

Output errors never stop `/scan`. Without `OUTPUT_URI_PREFIX`, or with it set to the empty string (as on the Worker), the route answers 503 `output_not_configured`. A local `file:///` output is also compared with the tables by filesystem identity: the longest existing ancestor is canonicalized and the comparison is case-insensitive, so a symlinked or differently cased spelling of the table directory is refused. The same check (`local_roots_overlap`, now from `axon-scan-leaf`) applies to every actual sink root a task selects, through `check_sink_root`. An invalid or overlapping one is logged at startup, and the route answers 503 `invalid_output_config`. Errors are checked in the Worker's order:
1. credentials (an unreadable one is 401);
2. configuration;
3. admission;
4. body;
5. JSON and contract version;
6. identity;
7. the output.
- Every task's sink root must lie inside it, with no `_`-prefixed (reserved) segment below it.
- S3 output uses the `AWS_*` settings. `OUTPUT_AWS_ENDPOINT`, `OUTPUT_AWS_REGION`, `OUTPUT_AWS_ACCESS_KEY_ID`, `OUTPUT_AWS_SECRET_ACCESS_KEY` and `OUTPUT_AWS_ALLOW_HTTP=true` override them for the output store alone, so the output can hold read-write credentials while the tables stay read-only.
- Writes are create-only (`If-None-Match: *`).
- With `ENABLE_TEST_LOCAL_STORE=1`, `OUTPUT_LOCAL_STORE_ROOT` maps the output bucket to a local directory.

**Operational guards (Milestone 3 PR 7).**
- **STOP**: after credentials and configuration, before admission and **again once a request holds its slot** (a STOP set while it queued still refuses it), `/scan` and `/v3/tasks` read the STOP record `<OUTPUT_URI_PREFIX>_ops/stop.json` (reused for `STOP_CHECK_MS`, default 1000, **at most 2000**: a larger value is refused at startup; 0 reads it every request; refreshes are serialized, so a slow older read never replaces a newer one, and a request that waited for a refresh gets a read no older than itself) and answer `503 stopped` with `Retry-After: 5` while it exists, `503 stop_unknown` when it cannot be read (fail closed). In-flight tasks drain, and a running task makes **no new write** once STOP is seen (each write checks the record first; cleanup deletes pass). STOP reads are counted with the output operations.
- **Fail closed on a broken output**: an `OUTPUT_URI_PREFIX` that is set but unusable (invalid, overlapping the tables, or a store that cannot be built) refuses every task (`/scan` and `/v3/tasks`: `503 stop_unknown`), since its STOP record cannot be read. An executor with **no** output must say so explicitly with `SCAN_ONLY=1` (`/scan` only, no STOP record; `/v3/tasks` answers `output_not_configured`); without either, startup fails.
- **Admission**: `MAX_QUEUED_TASKS` requests (default 0: a saturated executor answers `503 busy` at once) may wait up to `QUEUE_WAIT_MS` (1000) for a slot; beyond that `503 busy` with `Retry-After: RETRY_AFTER_SECS` (1). A waiting request's queue place is released however the wait ends (a dropped request included).
- **`GET /v1/metrics`** (the shared secret): in-flight and queued requests, admissions, refusals (busy, stopped, unauthorized), busy milliseconds, the STOP state and object-operation counts (table ranged GETs; output GET/PUT/LIST/DELETE and bytes).
- **Control bucket**: `CONTROL_BUCKET` keeps control records (`_control/` and `_ops/` segments: seals, fences, execution records, STOP) in their own bucket under the same keys, reached with `CONTROL_AWS_*` (each falling back to `OUTPUT_AWS_*`; `CONTROL_LOCAL_STORE_ROOT` in test mode). The executor only reads there (seals of its inputs, STOP), so its control credentials can be read-only.

Optional settings: `LISTEN_ADDR` (default `0.0.0.0:8080`), `MAX_CONCURRENT_SCANS` (available parallelism), `MAX_BUFFERED_BYTES` (1 GiB total, divided among concurrent scans), `MAX_BODY_BYTES` (1 MiB), and `REQUEST_TIMEOUT_MS` (120000). The timeout includes body reading and scan execution, reserving 10% of the remaining lease, at least 100 ms and at most 2 seconds (and no more than half the remaining lease), for returning the leaf result. `MAX_CONNECTIONS` (1024), `HEADER_TIMEOUT_MS` (10000), and `SHUTDOWN_DRAIN_MS` (defaults to `REQUEST_TIMEOUT_MS`) bound connection handling and shutdown. `MAX_CONNECTIONS` is clamped to the soft open-file limit (`RLIMIT_NOFILE`, as `ulimit -n` reports it) less 64 descriptors reserved for the listener, stdio and object-store reads, with a log line at startup when it is lowered; raise the limit to accept more connections. A limit of 64 or less leaves no connections, and startup fails with an error saying so. SIGINT and SIGTERM close the listener and gracefully drain active requests. Set `LEAF_LOG_LEVEL=debug` to log successful scan requests.

Build the image from `dist-exec/` with `docker build -f crates/native-executor/Dockerfile .`. Example Cloudflare Containers configuration (the accompanying Worker must forward requests to the container; this snippet does not deploy it):

```toml
[[containers]]
class_name = "NativeExecutor"
image = "./crates/native-executor/Dockerfile"
image_build_context = "."
max_instances = 2

[[durable_objects.bindings]]
name = "NATIVE_EXECUTOR"
class_name = "NativeExecutor"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["NativeExecutor"]
```

Supply the environment and secret to the container through the container's Worker integration. Do not put credentials in the config file.

Pin the base images by digest for reproducible production builds.

`Dockerfile.dockerignore` beside the Dockerfile applies to the workspace-wide build context when Docker builds this Dockerfile. Wrangler's Containers build ignores per-Dockerfile ignore files and reads only `.dockerignore` at the context root, so `dist-exec/.dockerignore` mirrors it (a test keeps the two in sync). Without it, `target/` and `node_modules/` directories would be sent as build context.

## Shared tenant limits for native V3 attempts

A coordinator can close a query and free its grant while a buffering proxy keeps
a native handler alive. To bound those copies, configure a dedicated pool of
V3 executors with a shared attempt store. Every physical delivery gets a
fresh, worker-generated 128-bit token, even if the task, fence and invocation
ID are identical. All workers in the pool must use the same policy and store.

### Configuration

Use a separate dispatch secret held only by tenant-aware coordinators.
Authenticate the end user at the front door. Executors require exactly one
valid `x-leaf-shared-secret` header on V3 dispatches and derive the tenant
from the validated `<tenant>_<suffix>` execution ID. A client-supplied tenant
header cannot select a share. Anyone holding the dispatch secret can act for
any configured tenant. Never give it to clients. Use a separate pool and
secret for legacy scans and COUNT qualification.

Set `AXON_WORKER_TENANTS` to a JSON array with no user credentials. For
example, this policy needs at least two local slots and 320 MiB of worker
buffer capacity. To allow the second tenant 256 MiB per slot on a two-slot
worker, provision at least 512 MiB of worker buffers.

```json
[
  {"id":"alpha","max_cpu_slots":1,"max_memory_bytes":67108864},
  {"id":"beta","max_cpu_slots":1,"max_memory_bytes":268435456}
]
```

- Configure 1–256 unique tenants, matching the front-door IDs. Each gets
  1–512 concurrent attempts across the native pool. Keep the total slots
  and bytes within each worker's `MAX_CONCURRENT_SCANS` and `MAX_BUFFERED_BYTES`.
  The per-attempt buffer share is the smaller of the worker budget divided
  by worker slots and the tenant budget divided by tenant slots, rounded
  down. Use at least four bytes per slot for the join and sort subdivisions.
  Allow headroom for bodies, codecs, transient allocations and other services.
- Use a **dedicated AWS S3 bucket** in `AXON_ATTEMPT_BUCKET`. Set
  `AXON_ATTEMPT_AWS_REGION`, `AXON_ATTEMPT_AWS_ACCESS_KEY_ID` and
  `AXON_ATTEMPT_AWS_SECRET_ACCESS_KEY` through the deployment's secret manager.
  Set `AXON_ATTEMPT_AWS_SESSION_TOKEN` for temporary credentials. Rotate these
  settings before expiry. The binary uses explicit credentials for this
  bucket and will not fall back to table, control or output credentials.
- Grant the worker identity read and conditional create/replace access on
  `worker-attempts/v1/<tenant>.json` only. S3 must report absent keys as
  missing. Supply narrowly scoped list permission if required, or pre-create
  the initial records with the same policy before restricting access.
  Forbid deletes, expiration, old-version restoration and unconditional
  overwrites. Keep coordinator control permissions read-only at workers.
  Protect the bucket from other writers. The binary rejects overlap with
  configured table, output and control bucket names.
- Omit the policy and all attempt settings to keep legacy behavior.
  Partial configuration, COUNT qualification and scan-only mode are
  incompatible with this policy. With the policy enabled, `/scan` returns
  403. The hosted Worker does not pass these settings to containers.
  Configure the native service directly. Drain old workers and pending
  requests before rollout, rollback or changing policy. Mixed pools bypass
  the limit.

### Accounting and recovery

A request must pass the global connection, body and concurrency guards.
After authentication and envelope parsing the worker obtains a local
permit and conditionally records a charge before operator I/O. A busy
worker or fleet returns retryable `503 busy`. An unknown tenant gets 403.
Invalid records, policy mismatch or an unavailable ledger return
`503 worker_admission_unavailable`. Do not retry these as ordinary busy
responses. Each admitted task commits an acquire and a release. A warm
worker can use the last confirmed ledger versions to avoid preliminary
reads. Budget for reads and retries after migration or contention. Each mutation is bounded
to 16 rounds and five seconds. Responses wait for release only within
the remaining worker and task deadlines. If the budget expires, the original
outcome is preserved and the release continues in a separate actor.
A dropped HTTP future signals the same actor to finish release even if
a conditional create is already in flight.

Monitor `worker_tenants` (local gauges and refusal counts) and
`worker_attempt_ops` (store calls and byte counts) on `/v1/metrics`.
Inspect the store's `active` tokens for fleet occupancy. A crash or lost
write acknowledgement can strand capacity. No timer, coordinator
cancellation or STOP releases a worker token. On `claim_unconfirmed`,
`release_unconfirmed` or unresolved admission failures, stop dispatch,
fence the entire prior pool and drain all handlers, retries, proxies and
pending store writes.
Retain the records for audit. Start a coordinated replacement with an
empty dedicated bucket only after proving the prior pool cannot resume.
Never clear tokens solely because a deadline elapsed.

The limit covers native V3 handler concurrency and operator buffer shares.
It does not bound CPU time, resident memory, pre-admission HTTP buffers,
asynchronous cleanup, provider work after handler exit or other execution
environments. Monitor process and cgroup limits independently.

### Reusing sealed reducer input metadata

With `AXON_WORKER_TENANTS` configured, the worker can reuse a verified
seal, completion receipts and manifest pages across hash partitions of the
same single-input `FinalAggregate`. This is enabled by default. Set
`AXON_REUSE_REDUCER_METADATA=0` before startup or set
`Config.reuse_reducer_metadata = false` in an embedding to require fresh
reads. Disable reuse if storage access depends on individual task credentials
or the operator needs to detect later deletion or replacement on every read.
The commit protocol treats these documents as immutable. A verified copy
can continue to satisfy the original reference until it expires.

The worker divides the bytes left over after all tenant memory reservations
equally among tenants. Each cache is limited to the smaller of that allowance
and 32 KiB, including a fixed 16-entry table, keys, payloads and an allowance
for allocation overhead. Reuse is skipped when space is insufficient, the
operator has one partition or the pool has no tenant policy. There is no
change to per-task buffer shares. A hit still reserves the declared bytes
and checks the size, digest, document, identity and schema.

Each tenant retains at most one input scope on a worker. It binds the backing
store, authorized and input roots, execution, plan, stage, schema and exact
seal reference. A new scope replaces the old one when it stores a document.
Entries expire together ten seconds after the scope starts, without renewal
on a hit. Expired bytes are reclaimed on the next access or worker teardown.
Every invocation still passes admission. Part bodies, STOP records, leases,
task fences and publication checks always follow their existing store paths.
