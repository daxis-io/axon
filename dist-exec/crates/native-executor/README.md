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

On Linux, set `MAX_PROCESS_BYTES` to cap virtual address space for the entire worker, including native codecs, Tokio threads, allocator arenas and all concurrent requests. The executor lowers both soft and hard `RLIMIT_AS` before starting Tokio and preserves any tighter inherited bound. It refuses to listen unless the observed mappings, `MAX_BUFFERED_BYTES` and one `MAX_BODY_BYTES` per slot fit below the effective ceiling. This requires `/proc/self/status`. Leave the variable unset for inherited limits only. Other platforms reject an explicit setting.

Allow headroom above that startup minimum for future mappings and untracked overhead. An infallible allocation can still abort the worker at the ceiling and interrupt every task on it. Use a supervisor and a cgroup memory limit for resident memory, and test with the deployment's actual allocator, thread count and codecs.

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
