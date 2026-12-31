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
   │  checks the secret again · binds each id to its request · keeps the final answer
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

**Why the coordinator is a container behind a per-execution Durable Object** (the documented
equivalent of "Worker + one Durable Object per execution"): the planner and drivers are native
Rust (Delta Kernel's default engine, `object_store`, DataFusion-free but tokio-based) and do not
build for wasm32. The per-execution Durable Object owns what must be per execution and durable
(the answer, the coordinator index, the deadline alarm and the authenticated hop). The
coordinator handles planning, execution slots, queueing and STOP polling. The default
single instance makes its slot limits global. With multiple instances, each coordinator
has its own slots and queue. All instances share one durable spend ledger and STOP root.

**Two entries.** `worker/src/index.js` is the **hosted** entry (`wrangler.hosted.toml`'s
`main`): it has no container stand-in at all and always requires the hosted authorization.
`worker/src/local.js` is the **local** entry (`wrangler dev --local` only: `bench-local.sh`,
`e2e-fanout.sh`): with `LOCAL_CONTAINER_STUBS = "1"` the two Containers classes forward to
loopback processes (`COORDINATOR_URL`, `NATIVE_EXECUTOR_URL`) through the same `fetch` interface a
container port offers; it refuses outright any real container, any hosted setting
(`ALLOW_HOSTED`, `CLOUDFLARE_ACCOUNT_ID`, `SPEND_CAP_USD`, `BUCKET_ALLOWLIST`) and any non-loopback
target. Both build on `worker/src/shared.js`; the hosted bundle (index, shared, lib) never names
the local settings (`tests/hosted_config.rs`).

### Optional coordinator pool

The checked-in configuration starts a single coordinator on demand. Public hosted
deployments can opt into two, three or four independent coordinators. Use one
Execution namespace, the same catalog and credentials, and identical output, control,
STOP and budget settings across the pool. Keep the application-managed scheduling
policy. Set the CoordinatorContainer `max_instances` and the string-valued Worker
variable `COORDINATOR_INSTANCES` to the same width. Provision one scan Worker service
per coordinator, each with its own isolate admission guard, pointing to the same
table and exchange bindings. Supply exactly that many distinct HTTPS origins in
`LEAF_ENDPOINTS`, comma-separated in stable index order, without trailing slashes.
Separate origins must actually resolve to independent services. The Worker cannot
verify the placement or the provider's configured capacity from an origin string.
The native executor pool is still shared. Private and bounded export deployments
retain their single coordinator.

For example, in a two-coordinator deployment the Worker variables would include

```toml
COORDINATOR_INSTANCES = "2"
LEAF_ENDPOINTS = "https://scan-a.example.invalid,https://scan-b.example.invalid"
```

Each hosted multi-instance coordinator admits one execution, two queued executions and
one planner. These fixed partitions keep the four-instance pool within the original
4/8/4 ceilings. Smaller pools leave some of that capacity unused. Skew can yield
a busy response even while another process is idle. No other coordinator retries
that work. The estimates endpoint and metrics endpoint use index zero. For pooled
metrics, the response headers `x-axon-coordinator-index` and
`x-axon-coordinator-instances` distinguish that single process from fleet totals.

With tenant credentials, the entire policy must fit each individual coordinator.
In a hosted pool, each member has one planning slot, one running slot and one
scan origin. This permits a single tenant with one outstanding grant across
the fleet. Its CPU slots must fit that one scan origin and the native pool.
An incompatible policy returns a refusal before starting a container. Keep
a single coordinator for larger tenant policies, or use separately configured
local coordinators for qualification. The shared grant store still enforces
each tenant's limits across replicas.

The default placement policy hashes the ASCII execution ID with FNV-1a modulo
the pool width. The optional [two-choice policy](worker/PLACEMENT.md) compares
two candidates on first submission. The Execution Durable Object persists the
chosen index before dispatch. Existing records with no index belong to the
original coordinator at index zero. The same
owner handles a resubmission, status, cancellation and deadline alarm. An in-flight
duplicate receives 409. Cached results remain replayable. If a saved index is
unavailable, the operation fails closed. A process restart can lose in-memory
status. Recover ambiguous attempts against durable markers and published results
before admitting replacement work.

**Resize only after draining all coordinators.** Pause new submissions and
reconcile every in-flight and queued execution and open reservation. Let the old
containers stop before changing the pool or endpoints. A per-container generation
check refuses a stale running configuration. It cannot enforce a fleet-wide drain
or safely support a mixed-version rollout. Preserve the control root, credentials
and previous owner assignments through recovery. Avoid removing an index while
its records still need control operations. No request fans out to boot all processes.
Each used container has its own idle tail, which must be included in cost analysis.

The local entry accepts `COORDINATOR_URLS`, a JSON array encoded as a string of
distinct `http://127.0.0.1:PORT` origins, one per index. The existing
`COORDINATOR_URL` works for a singleton. The local fixture launcher binds each
process to a different scan service and keeps one shared exchange.

Only the local entry additionally accepts `COORDINATOR_INSTANCES = "8"`.
This qualification setting requires eight loopback origins in stable index
order. The launcher controls the running, queued and planning limits on each
native process independently. Keep one running slot per process when comparing
four versus eight lanes. Use separate trial namespaces and reconcile the
shared spend ledger before retiring either pool. The public hosted limit
remains four and the private paths remain singletons.

## Authentication at every hop

| Hop | Credential | Refusal |
|---|---|---|
| client → front door Worker | `x-axon-coordinator-secret` carries the configured tenant credential or the shared default described below. Hosted authorization precedes Durable Object, container and R2 calls | 401 / 503 `hosted_not_authorized` |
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

### Optional tenant admission

By default query and management routes use `COORDINATOR_SECRET`. Enable separate
admission shares for the ordinary front door by supplying `AXON_TENANTS` as a secret
to the Worker and the Rust service. The hosted Worker passes it only to the
coordinator container. The local stand-in needs the same setting on both processes.
Store a JSON array of 1–256 entries within 64 KiB. Each entry has exactly these fields.

| Field | Meaning |
|---|---|
| `id` | Unique permanent name of 1–32 ASCII letters, digits or hyphens |
| `secret` | Unique high-entropy credential of 32–128 ASCII letters, digits, underscores or hyphens, distinct from the operator and executor secrets |
| `max_outstanding` | Positive maximum simultaneous requests, shared by queries and estimates |
| `max_cpu_slots` | Positive maximum concurrent driver task slots across the tenant's executions |
| `max_memory_bytes` | Positive maximum total task reservations in bytes across those executions |

Use JSON safe integers for sizes and counts. Supply tenant credentials over TLS
in the existing `x-axon-coordinator-secret` header. The operator credential then
works only on `/v1/metrics` and cannot submit queries. Each execution ID must start
with the authenticated tenant's exact name followed by an underscore and a nonempty
suffix, for example `analytics_run42`. The full ID retains the 64-byte limit.
Authentication and this prefix bind retries, receipt lookup, status and cancellation.
An unrecognized credential gets 401. Cross-tenant access is refused. The Worker
separates tenant receipts from the legacy Durable Object namespace and looks up
current credentials when an alarm fires. It never saves credentials in a receipt.
Drain the old coordinator and pending alarms before switching modes or removing a tenant.
Use a fresh output prefix on migration, keep tenant names stable, rotate secrets in
both places together and give the coordinator container a fresh start.

**Sizing.** The sum of outstanding limits must fit both `MAX_CONCURRENT_EXECUTIONS`
and `MAX_PLANNING`. The sum of CPU slots must fit **each** outbound HTTP client
pool. Each pool has its endpoint count times `LEAF_CONCURRENCY` (default 1) or
`NATIVE_CONCURRENCY` (default 2) slots. The coordinator refuses overcommitted
settings. For example, with one endpoint per pool, two tenants with two slots
each need both concurrency settings at least four. Provision the corresponding
workers and size the sum of tenant byte budgets for available capacity, leaving
space for decoders, planning, runtime overhead and other processes. An empty
or malformed policy fails closed. Omit the variable entirely to use shared mode.
This setting is for the ordinary hosted and local front door. Private export,
private COUNT and the dedicated synthetic qualification profile use separate
authority and execution IDs.

After planning, the coordinator reserves the smaller of the available dispatch
width and the number of slots the remaining byte budget can fund. The charge per
slot uses the heaviest possible stage, including native scan floors, reduction
buffers, join and sort DataFusion pools, output buffers and a possible broadcast
probe. The driver runs stages sequentially and both its scan and native widths
are capped by the reservation. This can overreserve, particularly for small scans.
A single slot over budget gets `422 tenant_memory_limit` before a spend reservation.
Estimates report `tenant_memory_bytes` for this condition. Temporary contention gets
`429 tenant_busy` and `Retry-After`. The actor retains its share until release or
failure, including cancellation and draining after a disconnected client.
Operator metrics expose `tenants` with current and peak slots and reservations,
outstanding requests, limits and refusal counts.

### Admission across coordinator replicas

With `AXON_TENANTS` set, all ordinary coordinators for one deployment must use
the same strongly consistent control store, output prefix and tenant policies.
Admission requires atomic create and replace by ETag. Give coordinators access
to `<authorized root>_ops/tenants/<id>.json`. Protect this prefix from writes
by clients and executors, object expiration, deletion and restoration of older
versions. An absent key is initialized on the first request. Shared mode
without configured tenants does not access these records.

The coordinator reserves one outstanding request before planning. Estimates
release it when planning ends, even on a disconnect. They consume no task
slots and leave the spend ledger alone. A query promotes its reservation to
include slots and bytes before reserving spend. Each mutation reads the latest
record and conditionally writes its successor. In an uncontended deployment
the grant mutations cost two reads and two writes per estimate and three
reads and three writes per successful query. Add one grant read at the
publication gate and polling while queries are active. Budget for control
requests, including refusals and retries. A tenant record can occupy at most
256 KiB. An update gets up to 16 attempts and five seconds, shortened by the
remaining admission deadline for arrival and dispatch.

Each invocation has a fresh operation ID independent of the execution ID.
The store contains policy limits and active grant metadata, never the tenant
secret. An unreadable, inconsistent or over-cap record prevents new admission
with `503 tenant_admission_unavailable`. Inspect the operator counters
`tenant_admission_unavailable` and `tenant_release_unconfirmed`. The latter
also counts grants retained after inconclusive settlement. Existing share
gauges remain local, including provisional reservations. The authoritative
record is per tenant.

**Status and cancellation across coordinators.** Authenticated tenants can
send `GET /v1/queries/<id>` and `POST /v1/queries/<id>/cancel` to any
coordinator that shares the deployment's control store. A local hit still
uses the in-process control or receipt. On a miss, the coordinator looks
for one live grant in the caller's tenant record. A second arrival with the
same ID cannot take another grant while the original exists. The shared
record has no result payload. A remote GET returns `planning`, `admitted`
(slots reserved, possibly still queued) or `cancelling`. Before grant creation
and after release it returns 404. Read finished answers from the original
coordinator or its receipt. Shared-credential mode remains local.
Remote controls have a separate per-tenant concurrency limit on each
coordinator of `min(max_outstanding, 8)`. At capacity these requests
return `429 tenant_busy` without starting another storage read.

Remote cancellation first resolves the grant and then conditionally sets
`cancel_requested` on that exact operation. A normal remote cancel costs
two reads and one conditional write. Retries inside the coordinator cannot
target a later use of the ID. A replacement during the write gets 409.
Use a fresh ID for each new query, including after a client-side timeout.
A 202 acknowledges a cancellation request. It does not establish settlement,
worker drain or a refund. A cancellation racing the final publication decision
can be too late. STOP and recovery retain their separate fencing rules.

Each coordinator polls once per active tenant after each `STOP_POLL_MS`
interval (500 ms by default, with a 50 ms minimum for tenant polling).
Polls stop when the last local query for that tenant exits. A missing,
inconsistent or unreadable grant cancels affected local work. A grant read
can take up to five seconds. The query driver also checks the exact grant
before publication, even for queries shorter than one polling interval.
Requests already buffered at a proxy and native blocking work can outlive
cancellation. Terminal status, physical memory isolation and the drain of
worker attempts need separate monitoring. Drain older coordinators before
rolling out the additional grant field.

A crash, ambiguous storage timeout or unsettled execution can strand a grant.
There is no time-based reclamation. Keep the grant while its owner might still
dispatch. For manual recovery, halt admissions, fence and reconcile prior work, drain
all old coordinators and workers and confirm that pending writes have settled.
Keep the old prefix for cleanup and audit. Use a fresh isolated prefix for a
coordinated rollout or policy change, carrying forward outstanding spend and
STOP decisions. Never run a mixed fleet of old and new admission code. A fresh
prefix alone cannot fence work with the old prefix.

A slot represents a driver task, regardless of CPU time or internal parallelism.
Retries, delayed cancellation at a remote executor and process restarts can leave
physical work outside those reservations. For a dedicated native V3 pool,
[configure the shared attempt store](../native-executor/README.md#shared-tenant-limits-for-native-v3-attempts)
on every executor to keep each buffered copy charged through handler exit.
The attempt policy and bucket are independent of coordinator grants. Never
forward front-door credentials to the worker. Use process and cgroup limits
for resident memory.
The hosted Worker's `NATIVE_TASK_BUFFER_FLOOR_BYTES` maps to the coordinator's
per-task `NATIVE_MAX_BUFFERED_BYTES`.
The catalog, spend ledger, STOP, table caps and physical executor queues remain
shared. All admitted tenants have access to the same allowlisted tables. Deploy
distinct catalogs and storage permissions for workloads requiring data separation.

Use the tenant slot and reservation gauges to observe admission. The existing
`coordinator_ops` response field samples shared counters over the execution
interval. It can include concurrent queries and omit earlier planning reads.
`queued_ms` measures elapsed time from arrival to admission, including work
before waiting for a slot. Neither field is suitable for tenant billing.

### Optional recovery after a coordinator exits

Leave `AXON_TENANT_RECOVERY` unset by default. The native front door accepts
`1` only with an authenticated tenant policy. The hosted Worker does not set
it. Enable this only after deploying an independent supervisor and a strongly
consistent control store with separate write authority on the fence prefix.
Coordinators need read access to confirmations. Tenants, workers, ordinary
coordinators and data writers must have no write access to that prefix.
An ordinary read-write key for the whole control bucket is insufficient
separation. This protocol trusts the supervisor. The server cannot establish
process exit or worker drain from an execution record.

1. Match an operation in the tenant record to its coordinator generation
   and all dispatched attempts. Permanently prevent further dispatch by
   that generation. Drain all workers, delayed attempts, retries and pending
   control writes. A missing heartbeat, HTTP cancellation, lease timeout or
   STOP alone is insufficient. Preserve the reservation on any uncertainty.
2. Confirm the same operation still holds the same grant. For an estimate,
   use an explicit JSON null for `execution`. For a query, use `never_started`
   only if no execution or owner slot was created. For `settled`, require a
   dispatched grant, a released owner slot for this exact operation and a
   validated published or fully fenced execution. Both cases require the
   legacy marker and this generation's marker to be absent. Inconclusive
   work, an orphaned marker and older independent owner tokens require
   separate reconciliation.
3. The supervisor may write one irrevocable confirmation, at most 4096 bytes,
   to `<authorized root>_ops/tenant-fences/<tenant>.json`. Copy the grant
   values exactly. An example for a terminated estimate follows.

```json
{"version":1,"tenant":"alpha","op":"r0123456789abcdef0123456789abcdef","execution":null,"slots":0,"bytes":0,"owner_fenced":true,"workers_drained":true,"outcome":"never_started"}
```

A new arrival at the outstanding limit or dispatch with no usable capacity
checks one confirmation. The normal uncontended path performs no extra reads.
A query confirmation can add five serial reads, including the confirmation.
The coordinator atomically replaces at most one grant in the existing
conditional update. Conflicting writes force a fresh read and revalidation.
A missing or mismatched confirmation leaves capacity charged. Malformed
records and failed storage reads return an unavailable response. The caller
must still fit both limits. No timer frees a grant. A stale confirmation
cannot release the replacement. Wait until the old grant disappears before
publishing another confirmation for this tenant. Retain evidence for audit.
This mechanism never refunds spend, closes an execution, removes a running
marker or deletes output. Reconcile those separately.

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

## Execution identity and replay

Save the exact UTF-8 body of `POST /v1/queries`, including pins, budget and deadlines. Give every
different intent a fresh execution ID. Whitespace or field order changes can also cause a
`409 execution_conflict`. Hashing the forwarded bytes preserves large integer versions across the
JS and Rust boundary. Service credentials are checked anew and excluded from the hash.

The ordinary Worker commits the binding, execution ID, coordinator index and cancellation alarm in one transaction
before sending. The binding includes the authenticated tenant ID (in tenant mode), configured
catalog, table and output prefixes, control bucket and synthetic profile digest. Keep a separate DO namespace per deployment trust boundary.
The host must bind the customer, invocation and frozen input to the ID and reauthorize disclosure.
Only a completed local aggregate with a pinned snapshot version, digest-shaped table and
execution IDs and no absolute deadline can replay after its *relative* timer changes. This
accommodates Turntable's local orders preflight. It requires the original and new compact
JSON to round trip without loss and every other field to match exactly. It never dispatches
work or extends an active deadline. The local adapter derives the ID from the contract,
host-selected invocation, snapshot, dates and status after checking the two input digests.

Local, hosted and private Workers use the same replay rules for `POST /v1/queries`.
A retry means the caller can resend the **same bytes and execution ID** after the
cause clears, respecting `Retry-After` when present. The Worker keeps the owner
and request binding and never sends a second POST on its own. Changing the table
prefix, catalog, output prefix, control bucket or synthetic profile changes the
binding. An otherwise identical retry then gets `409 execution_conflict`.

Keep client retries off while replacing **all coordinators first**, then deploy
the Worker, then enable client retries. An older Worker can cache a safe refusal
as final during rollout, but it also caches the new `ledger_charge_uncertain`
code as final. A Worker cannot tell if an older coordinator hid a committed PUT
behind a retryable error. Drain in-flight submissions and reconcile legacy retry
permissions before resending any request that could have retained a charge.
For rollback, disable client retries first and keep them off throughout rollback
and until the complete fixed stack is restored.

**Required before enabling client retries:** verify ETags, conditional writes and
same-key throttling on the real target bucket. Loopback tests do not prove them.

`detail.retryable` describes this submission only. The coordinator checks tenant
capacity and STOP before it reads the body, so a direct replay of an ID that already
has a final answer can get a retryable capacity or STOP answer first. Resending is
still safe while the coordinator keeps that answer (up to 1,024 finished entries): it
returns the final answer and does not run the query. The ordinary Worker's Durable
Object answers from its own record and never forwards such a replay.

| Response | Same-ID action |
| --- | --- |
| 429 `tenant_busy`, `global_budget_exhausted` | Retry after capacity returns. |
| 503 `tenant_admission_unavailable` | Retry after tenant admission recovers. |
| 503 `busy`, `control_unavailable`, `stop_unknown`, `stopped`, `ledger_unavailable` from the coordinator | Retry only with JSON boolean `detail.retryable: true`. A settled STOP cancellation stays final. |
| 503 `ledger_charge_uncertain` | No engine handoff. The charge may remain. Preserve the ID for reconciliation. No retry or replacement ID. |
| 503 before forwarding to the coordinator | Retry after correcting the mode, authorization, pool, container, readiness or intercept failure listed below. |
| Other 503 | No new dispatch. Treat as final unless reconciled. |

The pre-forward errors are `not_a_local_deployment`, `hosted_settings_in_local_entry`,
`hosted_not_authorized`, `private_not_enabled`, `private_binding_missing`,
`private_configuration_invalid`, `invalid_coordinator_pool`, `coordinator_unavailable`,
`coordinator_drain_required`, `container_in_local_entry`, `container_unavailable`,
`container_not_ready`, `container_config_stale`, `start_record_unavailable`,
`private_intercept_unavailable` and `private_intercept_failed`.
The outer Worker STOP check can return `stopped` or `stop_unknown` before claiming
an ID. It leaves the stored disposition unchanged. Bounded private export goes
directly to the coordinator and bypasses Execution DO replay entirely.
The advisory `hints_busy` reply is internal to placement and never settles a query.

Previously cached answers stay final across upgrades. The durable claim and answer
live in the Execution DO. A direct coordinator's bounded in-memory history alone
cannot provide restart protection. During submission a concurrent copy gets `409 execution_in_progress`.
After a transport error or restart an identical POST with an unresolved claim probes the
authenticated coordinator status route. The coordinator returns the SHA-256 of its received
request in `x-axon-query-sha256`. When two-choice placement inserts an absolute deadline,
the DO checks resubmissions against the original caller bytes and the status digest against the
bytes sent to the pinned coordinator. Only a matching finished entry can repair the DO's cached
answer. No second query POST is sent for an ambiguous claim. A missing entry, missing digest,
incompatible reply or unconfirmed publication yields `500 outcome_unknown`. Preserve the ID for
operator reconciliation. Issuing another ID can incur new work and charges.

The native coordinator binding lasts for the lifetime of the process entry
(up to 1,024 finished entries). The DO's claim outlives that cache. A crash before dispatch
can leave a claim with no native execution. A native restart or eviction can make an unrecorded
answer unrecoverable. Legacy DO records without a binding reject POST replay with
`409 execution_unbound`. Preserve their original evidence and drain pending requests before
rolling back to a release that lacks these checks. The separate bounded private export path
has its own launch claim and bypasses this DO.

## Saturation, deadlines and typed errors

- **Coordinator admission** bounds outstanding queries (planning, queued and running) by
  `MAX_CONCURRENT_EXECUTIONS + MAX_QUEUED_EXECUTIONS` at arrival. Excess requests receive
  `503 busy` with `Retry-After` before an actor starts. The waits for planning and execution
  slots share `QUEUE_WAIT_MS` measured from arrival. Planning and both waits also respect the
  query's latest safe start time, which leaves room for the commit protocol's clock skew.
- **Planning** uses a shared pool of `MAX_PLANNING` slots. When the pool has at least two
  slots, estimates can hold at most all but one. When there is only one, both routes share it.
  Estimates fail fast on contention and honor their request deadline.
- **Table limits** are optional. Set `MAX_OUTSTANDING_PER_TABLE` to a positive integer
  below the global capacity to keep a single busy table from taking all slots. Each request
  holds one permit per distinct physical catalog root through planning, queuing and execution.
  Estimates share these limits. Aliases and self-joins count once. If either input of a join
  is busy, both permits are released and the request gets `503 busy` before planning.
  Table permits are independent of the optional tenant settings. A workload touching
  many tables can saturate the shared pool when tenant settings are absent.
  Monitor `outstanding` (queries), `planning` (both routes)
  and `refused_table_busy` at `/v1/metrics`.
- **Cancellation** via `POST /v1/queries/<id>/cancel` or STOP interrupts planning and waits
  for capacity. The coordinator also abandons pending work when it observes a disconnect.
  It lets conditional writes settle, releases any owned marker and attempts to refund a
  known unused reservation. A failed refund increments `refund_unconfirmed` and may leave
  a charge for the current ledger window. It returns `ledger_charge_uncertain`. After the
  durable start, explicit cancellation and STOP use the commit adapter and a disconnected
  client can poll the result. Dropping a plan interrupts Delta Kernel's asynchronous GETs,
  body streams and listings. CPU work and blocking file reads already in progress can finish
  after the caller leaves or a planning slot is released.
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
  `422 budget_exceeded|plan_refused`, `429 global_budget_exhausted|tenant_busy`, `503 busy|stopped|stop_unknown`,
  `503 ledger_unavailable|ledger_charge_uncertain|control_unavailable|tenant_admission_unavailable`,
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
an unreadable record before any reservation write gives `503 ledger_unavailable`
with `detail.retryable: true` and `Retry-After`. Each attempt reserves under a random
operation ID in the record's `open` map before queuing.

S3 ledger writes use a dedicated client with transport retries disabled. The
bounded private export transport already disables retries. Ledger reads and
unrelated output operations keep their existing policies. A definite refusal
(403, 412 or 429) of the only reservation write permits retry. After any failed
write that may be repeated, the ledger rereads the exact operation before issuing
another conditional write. A later refusal cannot clear an earlier uncertain write.

An uncertain write is one with a timeout, dropped connection or 5xx. It can still
land later. ETags can derive from content, and a refund restores the earlier
content, so the ETag that a late write expects can become valid again. The late
write then brings the released charge back. The reservation therefore remembers any
uncertain reserve or start write. Its refund still runs, but every outcome is
`503 ledger_charge_uncertain`, even after a confirmed release.

R2 documents one write per second to a key and answers 429 above that. Reserve,
start and refund wait 1 s plus up to 250, 500, then 1000 ms of jitter after a 429
or an uncertain write, for at most 32 writes each. Reserve and start give up when
the next wait would pass the start cutoff, and refund when it would pass the
deadline. A refund that begins less than 1 s before the deadline, or after it, sends
at most one conditional write and ends within 1 s, whatever the result. The S3 client
does not expose `Retry-After`.

**Rate ceiling.** This limit predates the retry rules above. One ledger key covers the
whole deployment: every coordinator, workspace and table under the same
`OUTPUT_URI_PREFIX`. Each query writes it twice (reserve, then start or refund). If the
store allows one write per second to a key, the ceiling is 0.5 queries per second per
ledger key. An isolated query then normally meets one 429 at start, which adds less
than 1.25 s plus the extra requests. Concurrent queries queue for the key.

Only reserve advances the stored window. Refund checks the durable record even
after local expiry, so a slower coordinator cannot see a charge that this one
mistakenly considered expired. It releases only the matching open reservation.

After taking a running slot, claiming its marker and rechecking STOP, the coordinator
must receive a positive acknowledgement of consumption before both the start
cutoff and the window end. Consumption removes the open entry and keeps its
estimated USD, scan bytes and execution charge. After a 412, a 429 or an uncertain
write, a new start CAS requires a fresh read showing the exact reservation still
open within the original cutoff. A read never replaces the acknowledgement.

If start gives up, the driver is never called and the coordinator attempts a
conditional refund. Both mutations remove the same unique open entry and require its
ledger version. A delayed start PUT fails after a winning refund only while ledger
content cannot repeat, so an uncertain start is never retryable. If start met only
definite refusals, an acknowledged release permits `503 ledger_unavailable` with
`detail.retryable: true` and `Retry-After`. A missing entry, rolled window or lost
refund acknowledgement cannot prove which write won. These cases and unresolved
reservation writes return `503 ledger_charge_uncertain` without `Retry-After`, even
if the charge was actually released.

A start write that was applied but whose reply was lost stays final. This is
intended: the charge is kept, the driver does not run and the ID is not retryable.

For a refusal before a start PUT, a confirmed release or durable window rollover
preserves the original refusal, such as `busy` or `control_unavailable`. The
coordinator releases local slots first. It then runs the refund and the owner-scoped
marker cleanup side by side, including after a partial marker claim, and answers after
both. Cleanup stops at the deadline, to within the timer's 1 ms resolution, so it cannot
hold the answer or skip the refund. In that last millisecond it can still start one more
storage call; its result does not permit a retry. If a slot claim may have been sent, only an acknowledged release confirms the
cleanup. Otherwise the owner slot may still be held, now or later. The answer is
then a final `503 control_unavailable` without `detail.retryable`, or
`ledger_charge_uncertain` if the charge is also in doubt.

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
  check sees STOP, or admitted in the new running interval if it checks after resume. A competing
  run gets `409 execution_conflict`. The owner deletes its marker and releases its slot by CAS
  after publication or full fencing of a cancellation or expiry. A replayed delete can only
  reach that owner's key. An unresolved execution stays listed. A crash during acquisition or
  release can leave the slot held for reconciliation.
- STOP lists both current and pre-upgrade markers. It closes running executions, finishes
  interrupted fencing, and creates a fenced cancellation at the execution record key if no
  record exists yet.
  Start uses the same create-only key. If start wins the race, STOP cancels that record instead.
  The acknowledgement distinguishes cancelled, already settled, and tombstoned executions.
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

### Offline private COUNT lifecycle prototype

An unresolved marker blocks **new publication dispatch for the same execution**. Another execution in
the active generation can still register publication while STOP is clear. Exact replay of an already
registered publication returns its tracked row before the new-dispatch checks, without another dispatch.
Generation release requires every operation in the current epoch to be settled, across all executions.

STOP installation, publication fence and provider drain are separate status fields. The existing resume
verifier updates the fence and drain facts. Marker settlement leaves those facts alone and accepts verified
pending intents while STOP holds new work. Marker settlement requests carry the registered operation
identity and reject any caller `evidence` argument. A later removal leaves an earlier unresolved create
holding the generation. The [offline storage model](worker/PRIVATE.md#offline-count-marker-settlement)
defines what the trusted reader can establish. The prototype remains unwired.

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
`MAX_QUEUED_EXECUTIONS` (8), `QUEUE_WAIT_MS` (30000), `MAX_PLANNING` (4),
`MAX_OUTSTANDING_PER_TABLE` (unset by default), `RETRY_AFTER_SECS` (2),
`STOP_POLL_MS` (500, at most 2000), `MAX_TASKS_IN_FLIGHT` (8), `MAX_NATIVE_TASKS_IN_FLIGHT` (4),
`LEAF_MAX_BUFFERED_BYTES` (16 MiB: the leaf floor), `TARGET_TASK_BYTES` (32 MiB, positive; a
query's `target_task_bytes` may only lower it and is refused at zero),
`NATIVE_MAX_BUFFERED_BYTES` (256 MiB), `LISTEN_ADDR` (127.0.0.1:8090).

**Whole-file Parquet reads.** Enable `AXON_SMALL_PARQUET_READS=1` on every
coordinator first, then drain requests admitted under the old settings before
enabling the same flag on any scan Worker. For rollback, disable and drain the
Workers first. The default is off (`0`). Set the coordinator process environment
explicitly. A Worker binding alone cannot change the coordinator's estimate.
There is no per-task negotiation, so a Worker enabled alone can exceed its
reservation. Keep the coordinator bounds at least as permissive as the Worker
when changing the read policy.

With the coordinator flag on, both estimates and admission charge each candidate
aggregate leaf task the larger of the projected compressed bytes and the sum of
its file sizes. The bounds are eight files, 768 KiB each and 5 MiB total, excluding
deletion vectors and reserved synthetic tables. A file spanning two tasks counts
twice. The charge remains even if the Worker later falls back to ranges due to
key or memory checks. This is a planned scan charge per task. Track metadata
reads, retries and actual transferred bytes separately.

The [bounded scan Worker profile](../scan-leaf-worker/README.md) is an optional
further restriction on staging. Leave `AXON_SMALL_PARQUET_READS=1` on the
coordinator. Its full-task charge still applies when an individual file uses
ordinary ranges or a task has too little headroom for staging.

On the coordinator, `AXON_REDUCE_SEAL_READS` bounds concurrent task fence
reads per reduction. The default of 1 preserves serial fence
reads and serial totals verification. Explicit unsigned integers are clamped
to 1–4 and capped by reducer concurrency. Invalid values select 1.
Above 1, the two sealed totals can be read together when their combined
size fits the single stage outcome limit. Verification preserves plan order.
A failed seal can issue up to three extra fence reads, and reads across
active reductions add up. Include that fan-out in the object store budget.
This setting does not increase native task permits or executor slots.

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

- Admission slots are global only with one coordinator instance
  (`max_instances = 1`). The optional pool partitions the slots among
  processes. The ledger is durable and shared regardless.
- Planning runs before admission, bounded by `MAX_PLANNING`; it reads the Delta log and footers
  (billable GETs) even for a query the budget then refuses.
- The estimate model is linear and its throughput inputs are assumptions; the scorecard measures
  the same lines so the model can be recalibrated.
- The STOP poll interval (at most 2 s) controls the delay between reads. Scheduling and
  storage latency also affect observation time. Publication is fenced independently.
