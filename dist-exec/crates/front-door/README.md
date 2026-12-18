# axon-front-door

The coordinator front door of dist-exec (Milestone 3, PR 7): the production topology's entry
point and its operational guards. It admits a query, plans it with the existing coordinator
(`axon-scan-coordinator`), runs it with the existing drivers (`axon-dist-harness`), dispatching
leaf tasks to the scan Worker and native tasks to the native executor service, and answers
**only the published manifest reference**. In this PR it runs locally only (dry run); the
hosted shape is configuration with placeholders.

## Topology

```text
client ──x-axon-coordinator-secret──▶ front door Worker (worker/src/index.js)
   │  401 without the secret · STOP check through the CONTROL R2 binding (503 stopped)
   ▼
Execution Durable Object — one per execution (idFromName(execution_id))
   │  checks the secret again · keeps the final answer (a re-sent id replays it)
   │  · a deadline alarm (backstop cancel)
   ▼
CoordinatorContainer (Containers class; image crates/front-door/Dockerfile)
   │  checks the secret again
   ▼
axon-front-door serve (the coordinator process)
   │  credential · STOP · body · execution id · planning (catalog allowlist, metadata only)
   │  · per-execution budget · global ledger · admission (max running, bounded queue)
   │  · execution actor: the drivers with a RunControl and the absolute deadline
   ├─ leaf tasks  ──x-leaf-shared-secret──▶ scan Worker (crates/scan-leaf-worker) /v3/tasks
   └─ native tasks ──x-leaf-shared-secret──▶ front door Worker /native/* (checks the secret)
          ▶ NativeExecutor (Containers class, one of NATIVE_INSTANCES; checks it again)
          ▶ axon-native-executor (checks it a third time) /v3/tasks
   ◀── QueryResponseV1 { manifest: the sealed reference, metrics, estimate } (never rows)
```

**Private task bridge (opt-in, `worker/src/task-bridge.js`).** The coordinator's HTTP task client
needs two destinations a Container cannot otherwise reach privately. With `TASK_BRIDGE = "1"` the
coordinator is started with `LEAF_ENDPOINTS=http://axon-leaf.task.internal` and
`NATIVE_ENDPOINTS=http://axon-native.task.internal`, and before the start the coordinator Durable
Object registers exactly two hostname intercepts by bare hostname
(`ctx.container.interceptOutboundHttp("axon-leaf.task.internal", ...)`; `host:port` is the IP-rule
form; never `interceptAllOutboundHttp`) to the `TaskBridge` entrypoint. The bridge enforces the exact
host, HTTP and port 80 again: `leaf` calls the `LEAF_TASKS` Service binding, `native` calls a
`NativeExecutor` instance. Only POST of `/scan` or `/v3/tasks` with exactly `application/json`
(parameters allowed) and a 16 MiB bounded body passes. It forwards only `content-type` and the
coordinator's own `x-leaf-shared-secret` (still verified by the leaf, the Worker and the executor),
returns the response unchanged (status, `retry-after`, metrics header, typed errors) and applies the
hosted gate. Any 3xx from a destination is deliberately refused as 502 `task_redirect`: a task
destination never redirects and a redirect is never relayed. Without the binding, the entrypoint or
the intercept API the coordinator is not started (503 `task_bridge_unconfigured`).

*Configuration.* `wrangler.hosted.toml` has the bridge off and no scan Worker binding, so a
bridge-off deployment has no unresolved required binding. The opt-in lives in
`worker/wrangler.task-bridge.overlay.example.toml` (placeholders only): append it to a private copy
and deploy with `--var TASK_BRIDGE:1`. `tests/hosted_config.rs` checks the default has no service
binding and the overlay owns exactly `LEAF_TASKS`.

*Lifecycle (single flight, start record, stale refusal).* Per Durable Object, the non-mutating
bridge prerequisites (the `LEAF_TASKS` binding, the `TaskBridge` entrypoint and the intercept API)
are checked on every use, cold or warm, before any task client can run. A cold start is one
single-flight critical section: registration, then a durable `pending` start record that invalidates
any earlier committed one, then a storage flush (`storage.sync()`; a missing or failing flush refuses with 503
`start_record_unavailable` and no start), then `container.start`, the inactivity setup and finally the `committed`
record (the task destinations it was started with; non-secret). Concurrent callers share one
outcome; a failure clears the flight. A start that fails or is interrupted (reset, inactivity-setup
error) leaves `pending`, so an older committed record can never authorize the live process. A warm
container serves new work only under a committed record equal to the current settings, also after
the Durable Object was replaced. One exception keeps today's behavior: a warm coordinator with no
record at all (started before records existed) while the bridge is off is served unchanged, with no
stop. Anything else (pending, different, or absent in bridge mode) is stale: new queries get 503
`container_config_stale` and nothing is forwarded; status (`GET /v1/queries/:id`) and cancel
(`POST /v1/queries/:id/cancel`) of an already-running coordinator are forwarded as they are, even if the
bridge configuration is stale or incomplete (no registration, start or record write; neither dispatches
a task); every new query still needs the prerequisites and a committed matching record. This code never stops a container on a stale record: its in-flight count is
volatile and a restart does not prove quiescence. The existing idle timeout and alarm remain the
normal idle stop and are not relied on for safety here.

*Activation and rollback (operator procedure).* A single request is not a restart mechanism, and
STOP stays set from before quiescence until after the new code is verified.
1. Write the STOP record and wait for it to be effective. Keep it set for every step below.
2. Verify quiescence and record the readback: no running executions (status and coordinator
   metrics), no admitted task in the leaf or native executors, and the coordinator and native
   Container instance lists showing no running instance (stop an instance through the Containers
   API if the idle timeout has not; this code never does).
3. Upload and pin the exact Version ID. If the version does not exist yet, upload it with
   `wrangler versions upload` (with the private config copy; record the printed Version ID). For a
   rollback, use the recorded Version ID of the previously pinned version. Nothing is deployed by
   the upload.
4. Deploy that Version ID with immediate Durable Object code adoption, while STOP remains set and
   only after step 2:
   `wrangler versions deploy <VERSION_ID>@100% --durable-objects-code-update-mode immediate`
   (activation and rollback alike). `immediate` makes an active Durable Object reset and adopt the
   new code without waiting to hibernate; the default is `deferred` with a delay (300 s default), so
   never rely on it here. A gradual (partial) percentage is not allowed for this cutover. Record
   the exact command and the successful response of that command, which is the evidence for the
   requested strategy: `wrangler deployments status` does not expose the strategy (it is
   write-only), so no strategy readback is required or claimed. Separately record
   `wrangler deployments status` showing the intended pinned Version ID at 100% and no other
   version.
   The flag spelling and values (`immediate`, or `deferred <duration>`) were checked against the
   installed Wrangler 4.169.1 help (`wrangler versions deploy --help`) and the docs: Durable Object
   code updates
   (https://developers.cloudflare.com/durable-objects/deployments/durable-objects-code-updates/)
   and the Wrangler `versions` commands
   (https://developers.cloudflare.com/workers/wrangler/commands/workers/). No Wrangler minimum
   is stated for the flag itself; use the Wrangler version your help output confirms lists it.
5. Verify again that the coordinator and native Container instance lists are still empty (no
   instance started during or after the deploy). Clear STOP only if all of this evidence is
   recorded: (a) the earlier verified quiescence readback, (b) the successful
   `versions deploy ... --durable-objects-code-update-mode immediate` command and response,
   (c) `wrangler deployments status` showing the intended pinned Version ID at 100% only, and
   (d) the final empty coordinator and native Container lists. The same evidence applies to a
   rollback. A successful deploy command alone does not prove the cutover works; that is the
   staging gate's job.
6. The next authenticated call cold-starts the coordinator under the new code. A stale refusal at
   any point means an old process is alive: set STOP again and return to step 2.

*Evidence boundary.* `worker/test/task-bridge.test.mjs` uses fake containers and a local workerd
(Miniflare) run of the named `TaskBridge` entrypoint with two stand-ins. That proves entrypoint
routing, the request allowlist and the lifecycle logic. It does not prove that a real Container's
egress is intercepted, that bare-hostname rules match its DNS and HTTP traffic, or the production
behavior of intercept registration on a warm container. Smallest staging gate (no code change, run
by the operator on a staging-only Worker version, no public route): (1) cold start with the bridge on:
one authenticated estimate-free query reaches a leaf scan and a native scan and returns the typed
response; (2) warm reuse: a second query within the idle timeout makes no restart; (3) replacement with
the container warm: redeploy the same version (or evict the Durable Object) and confirm the next
query is served only because the committed record matches; after a settings change confirm 503
`container_config_stale`, no task call, and no stop until the operator procedure above has verified
quiescence and stopped the instance, followed by a successful cold start; (4) STOP: write the STOP record and
confirm queries refuse and an in-flight task ends with the typed stopped answer; (5) deadline and
cancel: a short deadline returns the typed deadline error and `POST /v1/queries/:id/cancel` ends the
execution; (6) verify the Container instance list is empty afterwards. Staging-owned R2 credentials
(table read, exchange, control, STOP read) and host-validated front-door ingress remain separate
operator inputs; the bridge adds no credential.

**Why the coordinator is a container behind a per-execution Durable Object** (the documented
equivalent of "Worker + one Durable Object per execution"): the planner and drivers are native
Rust (Delta Kernel's default engine, `object_store`, DataFusion-free but tokio-based) and do not
build for wasm32. The per-execution Durable Object owns what must be per execution and durable
(the answer, the deadline alarm, the authenticated hop); the coordinator container owns what
must be global (admission, STOP polling). One coordinator instance (`max_instances = 1`) makes
its admission global; the spend ledger is a durable record in the control bucket either way.

**Two entries.** `worker/src/index.js` is the **hosted** entry (`wrangler.hosted.toml`'s
`main`): it has no container stand-in at all and always requires the hosted authorization.
`worker/src/local.js` is the **local** entry (`wrangler dev --local` only: `bench-local.sh`,
`e2e-fanout.sh`): with `LOCAL_CONTAINER_STUBS = "1"` the two Containers classes forward to
loopback processes (`COORDINATOR_URL`, `NATIVE_EXECUTOR_URL`) through the same `fetch` interface a
container port offers; it refuses outright any real container, any hosted setting
(`ALLOW_HOSTED`, `CLOUDFLARE_ACCOUNT_ID`, `SPEND_CAP_USD`, `BUCKET_ALLOWLIST`) and any non-loopback
target. Both build on `worker/src/shared.js`; the hosted bundle (index, shared, lib) never names
the local settings (`tests/hosted_config.rs`).

## Authentication at every hop

| Hop | Credential | Refusal |
|---|---|---|
| client → front door Worker | `x-axon-coordinator-secret` = `COORDINATOR_SECRET`; then the hosted authorization (below) before any Durable Object, container or R2 call | 401 / 503 `hosted_not_authorized` |
| Worker → Execution DO | the same header, checked again | 401 |
| Execution DO → CoordinatorContainer | the same header, checked again | 401 |
| container → `axon-front-door serve` | the same header, checked again (every route but `/healthz`) | 401 |
| coordinator → scan Worker | `x-leaf-shared-secret` = `LEAF_SHARED_SECRET` | 401 |
| coordinator → Worker `/native/*` | `x-leaf-shared-secret`, checked by the Worker (every path; `/native/healthz` is answered by the Worker itself) | 401 |
| Worker → NativeExecutor DO → native executor | the same header, checked by the DO (every path, `/healthz` included) and the executor | 401 |

**Nothing billable before authorization.** `/healthz` and `/native/healthz` are answered by the
Worker itself (public liveness: no Durable Object, container or R2 call). Every other path checks
its secret, then the hosted authorization (`worker/src/lib.js` `hostedMissing`: `ALLOW_HOSTED =
"1"`, an explicit positive `SPEND_CAP_USD` (no default), a `STOP_OWNER`, the
`CLOUDFLARE_ACCOUNT_ID` secret and a `BUCKET_ALLOWLIST` covering every configured bucket), and
only then reads R2 (the STOP record) or calls a Durable Object; the container classes check the
same authorization again before they start a container. Without it the answer is `503
hosted_not_authorized` naming what is missing (never a value). The Execution alarm's backstop
cancel passes the same check. The local flag is no exception in the hosted entry: only the
separate local entry skips the hosted authorization (and refuses anything hosted). The Worker's
query body limit (64 KiB) counts UTF-8 bytes as the body streams.

`COORDINATOR_SECRET` must differ from `LEAF_SHARED_SECRET` (startup refuses equal ones), so an
executor credential can never submit queries. Comparisons are constant time. Secrets come only
from the environment (Worker secrets hosted); no answer, log line or error echoes them, and
account ids and id-like tokens in URLs are redacted (`hosted::redact`). Tests: `tests/front_door.rs`
(every coordinator route, the executor routes, a coordinator holding the wrong leaf secret),
`worker/test/front-door.test.mjs` (the Worker, each Durable Object, the stubs), and the dry run
(curl against every hop of the running stack).

**Executors keep separate credentials** (already supported): read-only table credentials
(`AWS_*`) and separate output credentials (`OUTPUT_AWS_*`) on the native executor. The scan
Worker has separate raw `TABLES` and `OUTPUT` R2 bindings, but it has no raw control binding.

### Token and permission matrix (hosted phase)

| Identity | Holds | Permissions | Never |
|---|---|---|---|
| CI deploy identity (Cloudflare API token) | `CLOUDFLARE_API_TOKEN` in CI | Account · Workers Scripts **Edit**; Account · Containers **Edit** (deploys the Workers, Durable Object classes and images); `wrangler secret put` for the Workers | R2 Storage Edit (cannot create, delete or reconfigure buckets) |
| Setup identity (separate token, a human) | used once per environment | Account · Workers R2 Storage **Edit** (create the buckets, mint the bucket-scoped S3 keys below) | used by CI or at runtime |
| Front door Worker | raw `CONTROL` R2 binding; container credentials | trusted control-plane code has raw control-bucket authority. The named `StopStatus` entrypoint exposes only presence of the configured STOP record | expose a control bucket operation through the scan binding |
| Coordinator (container env) | `TABLES_READ_*`, `OUTPUT_*`, `CONTROL_*` S3 keys | fixtures: **object read** only; exchange: read + write; control: read + write (commit records, running markers, STOP, spend ledger) | write to the tables |
| Native executors (container env) | `TABLES_READ_*`, `OUTPUT_*`, `CONTROL_READ_*` S3 keys | fixtures: read only; exchange: read + write (create-only parts, receipts); control: **read only** (seals, the STOP record) | write to the tables or anything in control (`_control/`, `_ops/`) |
| Hosted scan Workers | raw `TABLES` and `OUTPUT` R2 bindings; `STOP_STATUS` named Service binding | current scan code uses ranged GETs only on TABLES, but the raw binding is not read-only. OUTPUT is read + write. STOP_STATUS can only ask for STOP status | raw control bucket or default front-door entrypoint through these bindings |
| Stop owner (a named human) | the setup/coordinator output key, or any R2 client | write/delete `<output root>_ops/stop.json` | — |

R2 bucket-scoped API tokens give per-bucket Object Read / Object Read & Write; S3 uses IAM
policies on the bucket ARNs and prefixes.

## Saturation, deadlines and typed errors

- **Admission** (coordinator): outstanding requests (planning, queued and running) are bounded
  by `MAX_CONCURRENT_EXECUTIONS + MAX_QUEUED_EXECUTIONS` **at arrival, before the request gets
  an actor**: beyond it the answer is `503 busy` with `Retry-After: RETRY_AFTER_SECS` at once.
  `MAX_CONCURRENT_EXECUTIONS` run; planning (metadata reads before admission) is bounded by
  `MAX_PLANNING`; every wait (planning, admission) is bounded by what is left of `QUEUE_WAIT_MS`
  **counted from arrival**, and by the deadline. A refused query never starts an execution and
  may be re-sent with the same id.
- **Admission** (executors): the native executor's `MAX_CONCURRENT_SCANS` + `MAX_QUEUED_TASKS`
  (bounded wait `QUEUE_WAIT_MS`), then `503 busy` + `Retry-After`; the scan Worker's lease gate
  (`503 busy`, `Retry-After: 1`). The drivers retry `busy` at a new fence.
- **Deadlines** are absolute: `deadline_at_ms = received + deadline_ms` is fixed once, at
  arrival (queueing and planning count), and passed **unchanged** to the driver (its options'
  `deadline_at_ms`), so the driver's own replanning, every task envelope (executors cut it to
  their lease) and the commit closure all use that instant; nothing recomputes `now + remaining`
  (`tests/front_door.rs`: a replan that stalls for the whole deadline publishes nothing). The drivers race
  their work against it: at `deadline − clock skew` (the protocol refuses commits from then on)
  the run stops and the execution is closed **through the #160/#162 commit adapter**
  (`expire_deadline` → `DeadlineExceeded`); the answer is `504 deadline_exceeded`. A deadline that
  leaves no time to commit is refused before it starts (`504`).
- **Typed errors**: `401 unauthorized`, `400 invalid_request|invalid_execution_id|invalid_deadline`,
  `404 unknown_table`, `409 execution_in_progress|cancelled|execution_conflict`, `413`,
  `422 budget_exceeded|plan_refused`, `429 global_budget_exhausted`, `503 busy|stopped|stop_unknown`,
  `504 deadline_exceeded`, `500 task_failed {kind}|outcome_unknown|execution_failed`, each as
  `{"error", "message", "detail"}`.

## Spend guards (before admission)

`POST /v1/queries` plans the query (metadata only) and builds an **estimate** (`budget.rs`):
bytes to scan, planned tasks (leaf, native scan, native run), stages, parts, object operations
(GET/PUT), worst-case attempts (`max_retries`), CPU and wall seconds, and USD from
`config/pricing.json` (Workers requests and CPU, Durable Object requests and duration, R2 Class
A/B and storage, Container vCPU/memory/disk seconds; plus the model's throughput inputs). The
rates are **editable inputs, not truths** (the file says where they came from; a human checks
them before the hosted phase). The estimate is checked against the per-execution caps of the
spend-guard file (`config/spend-guard.{local,hosted}.json`; a request's `budget` may only lower
them) — **USD is checked at its worst case** (every retry used) — and then reserved against the
global ledger (USD, scan bytes, executions per window). The ledger is **durable**: one record,
`<authorized root>_ops/ledger.json` (in the control bucket), updated by compare-and-swap like
the commit protocol's records, so a restarted (or second) coordinator continues the same window;
an invalid or unreadable record refuses everything (`503 ledger_unavailable`). Before queuing,
each attempt reserves under a random operation id in the record's `open` map. Reserve and refund
retry confirmed conflicts and ambiguous writes by rereading that id. A refund only releases the
exact reservation if it is still open in its own window.

After taking a running slot, claiming its marker and rechecking STOP, the coordinator must get
a positive compare-and-swap acknowledgement that it consumed the open reservation in the current
fixed window. Consumption removes the entry but keeps the estimated USD, scan bytes and execution
charge. The ledger read and write share the earlier of the original start cutoff and the fixed
window end. Confirmed conflicts may retry without extending that cutoff, and the coordinator
rechecks time before handing off to the driver. A stale, missing or ambiguous reservation does
not start (`503 ledger_unavailable` with `Retry-After`), nor is it carried into the next window.
A timed-out or ambiguous write may have committed. It is not refunded even if the write did not
land. On refusal the local slots are released before owner-scoped marker cleanup, which remains
best effort if storage is unavailable. Retire older coordinators before relying on this gate.

The USD estimate prices the native executors' work, the
coordinator container awake for the run (until the deadline in the worst case) and each woken
container's idle tail (`model.container_idle_tail_seconds`, the 60 s inactivity timeout). `POST /v1/estimates` answers the estimate
and the check without admitting anything (the scorecard's client-side spend cap uses it).

## STOP (kill switch)

One record: `<OUTPUT_URI_PREFIX>_ops/stop.json` (`axon_object_commit::ops`), in the control
bucket when control records are split from data (below). Its presence means
stopped; every reader fails closed (unreadable or invalid counts as stopped). `_ops/` is a
reserved segment no sink can write, so executors can read but never clear it.

- `axon-front-door stop --owner NAME --reason TEXT` sets it, then **fences** (below) and only
  then acknowledges (`STOP acknowledged`; it exits non-zero, the STOP still set, if an execution
  could not be confirmed closed). `resume` clears it, `status` prints it (the same hosted guard
  applies to a hosted store, classified from the store the command would use: a `file:///` output
  with a real control bucket is hosted).
- **Previously admitted executions stay fenced after resume.** Before creating an execution,
  the coordinator claims `_ops/owners/<id>` using create or a generation-conditional update,
  installs `_ops/running/<id>~<owner>`, and reads STOP again. Admission is the final running
  read after the marker is durable and listable, not receipt of the request or acquisition of
  the owner slot. A request still waiting for its marker while STOP is swept is refused if that
  check sees STOP, or admitted in the new running interval if it checks after resume. A competing run gets
  `409 execution_conflict`. After a terminal record, the owner deletes its marker and releases
  its slot by CAS. A replayed delete can only reach that owner's key. An unresolved execution
  stays listed. A crash during acquisition or release can leave the slot held for reconciliation.
- STOP lists both current and pre-upgrade markers. It closes existing running records by CAS
  and creates a terminal cancellation at the execution record key if no record exists yet.
  Start uses the same create-only key. If start wins the race, STOP cancels that record instead.
  The acknowledgement distinguishes cancelled, already terminal, and tombstoned executions.
  If coverage could not be confirmed, retry STOP before resuming. Resume clears the switch, not
  terminal records. Use a new execution ID for a fresh query after resume and retain the terminal
  records. Retire older coordinator binaries before enabling new admissions.
- The front door Worker refuses new queries (`503 stopped`; no `CONTROL` binding is `503
  stop_unknown`). The coordinator refuses new queries and polls the record every `STOP_POLL_MS`
  (at most 2 s), **cancelling every running execution** through the commit adapter. A run that
  fails while STOP is set is reported `503 stopped` only once its record is confirmed closed; the
  driver's own settlement stands otherwise (`outcome_unknown` stays `outcome_unknown`).
- The scan Worker and the native executor refuse new tasks (`503 stopped`, `Retry-After: 5`)
  after credentials, before admission and again once a request holds its slot; a configuration
  that cannot verify STOP returns `503 stop_unknown` (only explicit scan-only configurations
  without output are exempt, and the scan Worker's exemption is local-build-only). Their in-flight tasks **drain**, and a native task makes no new
  write once STOP is seen (cleanup deletes still pass). The native executor reuses a read for
  `STOP_CHECK_MS` (at most 2 s). The Worker checks STOP before each task write.
  A write already past its gate may still reach storage after acknowledgement, even after its
  client times out. Neither a cache interval nor a client deadline bounds provider completion.
  The acknowledgement (also available with `stop --json`) reports `quiesced_by: null`.
  An outstanding task from a cancelled run may write unpublished objects after resume. Its
  terminal execution record still prevents publication.
  Keep unpublished objects for reconciliation. An executor reporting zero in-flight tasks
  measures local activity only.
- Rehearsed locally by `bench-local.sh` (see the dry-run report) and tested in
  `tests/front_door.rs`.

## Control records apart from data

With `CONTROL_BUCKET` set (`CONTROL_AWS_*`, each falling back to `OUTPUT_AWS_*`), every key with
a `_control` or `_ops` segment — the commit protocol's execution, stage, seal and fence records,
the STOP record and the ledger — lives in that bucket under the same key
(`axon_object_commit::SplitStore`), and the executors' data (parts, manifest pages, receipts)
in the exchange bucket. The native executor takes the same setting (it reads seals and STOP
there; it never writes control records). The hosted front door Worker retains its raw
`CONTROL` binding. The hosted scan Worker calls only the private `StopStatus` entrypoint
through a same-account Service binding, with no fallback to the exchange bucket. Both templates
must use the same canonical `OUTPUT_URI_PREFIX`; a missing service or mismatched root refuses
work. The scan build used for loopback tests is separate from the hosted build.
The hosted names are `axon-dist-bench-fixtures` (tables),
`axon-dist-bench-exchange` (exchange and results; a lifecycle rule expires abandoned attempts)
and `axon-dist-bench-control`; the local dry run uses the same three names on local R2.

## Hosted mode guard

Any configuration that reaches beyond loopback endpoints and local stores is **hosted**, and every
command (`serve`, `stop`, `resume`, `status`) refuses it unless **all** of these are present:
`--allow-hosted`, `--hosted-target cloudflare|aws-vm`, an explicit `--spend-cap-usd` (**no
default**: $50 is the approved figure the hosted configs pass; positive; it also caps the
coordinator's global ledger), `--stop-owner`
(free text, recorded in `/v1/metrics` and the scorecard), `--bucket-allowlist` covering every
bucket in use, and the account id in the environment (`CLOUDFLARE_ACCOUNT_ID` /
`AWS_ACCOUNT_ID`, well-formed). A refusal lists every
missing guard and prints no secret or account id (`tests/hosted_refusal.rs`). The hosted path is
not exercised in this PR.

A store is local only when its endpoint is loopback **and** it has static credentials **and** no
credential-discovery setting is present (`deploy::CREDENTIAL_DISCOVERY`: web identity, role ARN,
STS, container or instance metadata, profiles, SSO); every store's instance-metadata endpoint is
pinned to a closed loopback port. The classification reads the **effective** store configuration: every S3 store is built from the
same `AWS_*` settings the classification reads (object_store's own precedence: an
`AWS_ENDPOINT_URL_S3` wins over `AWS_ENDPOINT`; an `OUTPUT_AWS_ENDPOINT` / `CONTROL_AWS_ENDPOINT`
override replaces both), so what is classified local is what does the I/O; a process environment
holding an `AWS_*` store setting outside that list is refused at startup.

## Configuration (`serve`, environment)

`COORDINATOR_SECRET`, `LEAF_SHARED_SECRET` (required, distinct); `TABLES` (`name=uri,…`, the
allowlisted catalog); `OUTPUT_URI_PREFIX` (the authorized output root, shared with the
executors: results go to `<root>x/<execution>/`, the STOP record to `<root>_ops/stop.json`) and
`OUTPUT_AWS_*`; the table store (`AWS_*` read-only, or `ENABLE_TEST_LOCAL_STORE=1` +
`TABLE_LOCAL_STORE_ROOT` locally); `LEAF_ENDPOINTS`, `NATIVE_ENDPOINTS`, `LEAF_CONCURRENCY`,
`NATIVE_CONCURRENCY`; `PRICING_CONFIG`, `SPEND_GUARD_CONFIG`; `MAX_CONCURRENT_EXECUTIONS` (4),
`MAX_QUEUED_EXECUTIONS` (8), `QUEUE_WAIT_MS` (30000), `MAX_PLANNING` (4), `RETRY_AFTER_SECS` (2),
`STOP_POLL_MS` (500, at most 2000), `MAX_TASKS_IN_FLIGHT` (8), `MAX_NATIVE_TASKS_IN_FLIGHT` (4),
`LEAF_MAX_BUFFERED_BYTES` (16 MiB: the leaf floor), `TARGET_TASK_BYTES` (32 MiB, positive; a
query's `target_task_bytes` may only lower it and is refused at zero),
`NATIVE_MAX_BUFFERED_BYTES` (256 MiB), `LISTEN_ADDR` (127.0.0.1:8090).

## Hosted shape (configuration only)

- `worker/wrangler.hosted.toml` (front door, Durable Objects, both Containers classes) and
  `../scan-leaf-worker/wrangler.hosted.toml`: **placeholders only** — no account id, no secret,
  no route or DNS (`workers_dev = false`). `tests/hosted_config.rs` lints them (no ids or keys,
  placeholder buckets and URIs, classes consistent with bindings, migrations and exports, images
  present, `max_instances` ≤ 4).
- Containers: `scheduling_policy = "default"` (fixed for the comparison: the
  application-managed policy that honours `max_instances`), `instance_type = "standard-1"` for the
  coordinator (1/2 vCPU, 4 GiB RAM, 8 GB disk; `max_instances = 1`) and `"standard-2"` for the
  native executors (1 vCPU, 6 GiB RAM, 12 GB disk; `max_instances = 2`, equal to
  `NATIVE_INSTANCES`), and a 60 s inactivity timeout (`setInactivityTimeout`; an alarm destroys
  an idle container as a backstop) so idle instances scale to zero.
- The native executors' `TABLE_URI_PREFIX` is the tier's prefix inside the fixtures bucket
  (`r2://axon-dist-bench-fixtures/<TIER>/`), never the bucket root, so `ALLOW_ROOT_PREFIX` stays
  unset; they get the control bucket's **read-only** keys (`CONTROL_READ_*`), the coordinator the
  read-write ones. `../native-executor/tests/hosted_env.rs` starts the real native executor with
  the exact environment the hosted config produces (`worker/tools/hosted-native-env.mjs`).
- Images: `Dockerfile` (coordinator) and `../native-executor/Dockerfile`, base images pinned by
  digest, non-root users, no secret baked in (`tests/hosted_config.rs`). They are **never built
  on the deploying machine**: `.github/workflows/dist-exec-images.yml` builds both on a pushed
  `dist-images/*` tag (ubuntu-24.04 x64, buildx `--platform linux/amd64`) and pushes
  `ghcr.io/daxis-io/axon-{native-executor,front-door}:<sha>` with the built-in `GITHUB_TOKEN`
  (no Cloudflare credential in GitHub); `scripts/publish-images-to-cloudflare.sh` (guarded)
  copies each **by digest** to `registry.cloudflare.com/<account>/…:<tag>` with `crane` (a
  15-minute push **and pull** credential: pull reads the copied digest back), verifies the
  digest and writes a receipt, masking the account id in everything printed, crane's own stderr
  included; it needs the full hosted guard (an explicit spend cap and the bucket allowlist too); the hosted config's `image =` values are the
  receipt's registry references (`tests/images.rs` lints the workflow and the script).

## Limits

- One coordinator instance: its admission is global only while there is one
  (`max_instances = 1`); the ledger is durable and shared regardless.
- Planning runs before admission, bounded by `MAX_PLANNING`; it reads the Delta log and footers
  (billable GETs) even for a query the budget then refuses.
- The estimate model is linear and its throughput inputs are assumptions; the scorecard measures
  the same lines so the model can be recalibrated.
- The STOP poll interval (at most 2 s) controls the delay between reads. Scheduling and
  storage latency also affect observation time. Publication is fenced independently.
