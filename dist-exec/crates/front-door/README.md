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

**Why the coordinator is a container behind a per-execution Durable Object** (the documented
equivalent of "Worker + one Durable Object per execution"): the planner and drivers are native
Rust (Delta Kernel's default engine, `object_store`, DataFusion-free but tokio-based) and do not
build for wasm32. The per-execution Durable Object owns what must be per execution and durable
(the answer, the deadline alarm, the authenticated hop); the coordinator container owns what
must be global (admission, STOP polling). One coordinator instance (`max_instances = 1`) makes
its admission global; the spend ledger is a durable record in the control bucket either way.

**Locally** (`crates/dist-bench/scripts/bench-local.sh`, `e2e-fanout.sh`) there is no container
runtime: with `LOCAL_CONTAINER_STUBS = "1"` the two Containers classes forward to loopback
processes (`COORDINATOR_URL`, `NATIVE_EXECUTOR_URL`) through the same `fetch` interface a
container port offers; a stub refuses any non-loopback target. Everything else (the Worker, the
Durable Objects, the scan Workers, local R2) is the same code under `wrangler dev --local`.

## Authentication at every hop

| Hop | Credential | Refusal |
|---|---|---|
| client → front door Worker | `x-axon-coordinator-secret` = `COORDINATOR_SECRET` | 401 |
| Worker → Execution DO | the same header, checked again | 401 |
| Execution DO → CoordinatorContainer | the same header, checked again | 401 |
| container → `axon-front-door serve` | the same header, checked again (every route but `/healthz`) | 401 |
| coordinator → scan Worker | `x-leaf-shared-secret` = `LEAF_SHARED_SECRET` | 401 |
| coordinator → Worker `/native/*` | `x-leaf-shared-secret`, checked by the Worker | 401 |
| Worker → NativeExecutor DO → native executor | the same header, checked by the DO and the executor | 401 |

`COORDINATOR_SECRET` must differ from `LEAF_SHARED_SECRET` (startup refuses equal ones), so an
executor credential can never submit queries. Comparisons are constant time. Secrets come only
from the environment (Worker secrets hosted); no answer, log line or error echoes them, and
account ids and id-like tokens in URLs are redacted (`hosted::redact`). Tests: `tests/front_door.rs`
(every coordinator route, the executor routes, a coordinator holding the wrong leaf secret),
`worker/test/front-door.test.mjs` (the Worker, each Durable Object, the stubs), and the dry run
(curl against every hop of the running stack).

**Executors keep separate credentials** (already supported): read-only table credentials
(`AWS_*`) and separate output credentials (`OUTPUT_AWS_*`) on the native executor; separate
`TABLES` (read) and `OUTPUT` R2 bindings on the Worker.

### Token and permission matrix (hosted phase)

| Identity | Holds | Permissions | Never |
|---|---|---|---|
| CI deploy identity (Cloudflare API token) | `CLOUDFLARE_API_TOKEN` in CI | Account · Workers Scripts **Edit**; Account · Containers **Edit** (deploys the Workers, Durable Object classes and images); `wrangler secret put` for the Workers | R2 Storage Edit (cannot create, delete or reconfigure buckets) |
| Setup identity (separate token, a human) | used once per environment | Account · Workers R2 Storage **Edit** (create the buckets, mint the bucket-scoped S3 keys below) | used by CI or at runtime |
| Coordinator (container env) | `TABLES_READ_*`, `OUTPUT_*` S3 keys | tables bucket: **object read** only; output bucket/prefix: object read + write (commit records, STOP record) | write to the tables |
| Native executors (container env) | `TABLES_READ_*`, `OUTPUT_*` S3 keys | tables: read only; output prefix: read + write (create-only parts, receipts); `_control/` may be denied (IAM on S3; a separate bucket on R2); `_ops/stop.json` read | write to the tables, write `_ops/` |
| Scan Workers | `TABLES`, `OUTPUT` bindings | TABLES read; OUTPUT read + write | — |
| Stop owner (a named human) | the setup/coordinator output key, or any R2 client | write/delete `<output root>_ops/stop.json` | — |

R2 bucket-scoped API tokens give per-bucket Object Read / Object Read & Write; S3 uses IAM
policies on the bucket ARNs and prefixes.

## Saturation, deadlines and typed errors

- **Admission** (coordinator): `MAX_CONCURRENT_EXECUTIONS` run, `MAX_QUEUED_EXECUTIONS` wait at
  most `QUEUE_WAIT_MS` (never past their deadline), anything else is `503 busy` with
  `Retry-After: RETRY_AFTER_SECS`; planning (metadata reads before admission) is bounded by
  `MAX_PLANNING` with the same bounded wait. A refused query never starts an execution and may be
  re-sent with the same id.
- **Admission** (executors): the native executor's `MAX_CONCURRENT_SCANS` + `MAX_QUEUED_TASKS`
  (bounded wait `QUEUE_WAIT_MS`), then `503 busy` + `Retry-After`; the scan Worker's lease gate
  (`503 busy`, `Retry-After: 1`). The drivers retry `busy` at a new fence.
- **Deadlines** are absolute: `deadline_at_ms = received + deadline_ms` (queueing and planning
  count), propagated into every task envelope (executors cut it to their lease). The drivers race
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
an invalid or unreadable record refuses everything (`503 ledger_unavailable`). Only then does the query wait for
admission; a query refused at admission is refunded. `POST /v1/estimates` answers the estimate
and the check without admitting anything (the scorecard's client-side spend cap uses it).

## STOP (kill switch)

One record: `<OUTPUT_URI_PREFIX>_ops/stop.json` (`axon_object_commit::ops`), in the control
bucket when control records are split from data (below). Its presence means
stopped; every reader fails closed (unreadable or invalid counts as stopped). `_ops/` is a
reserved segment no sink can write, so executors can read but never clear it.

- `axon-front-door stop --owner NAME --reason TEXT` sets it, `resume` clears it, `status` prints
  it (the same hosted guard applies to a hosted store). Any client that can write the object can
  set it: it is independent of every running service.
- The front door Worker refuses new queries (`503 stopped`). The coordinator refuses new queries
  and polls the record every `STOP_POLL_MS`, **cancelling every running execution** through the
  commit adapter (`Cancelled`, nothing published; the answer is `503 stopped` naming the owner).
- The scan Worker and the native executor refuse new tasks (`503 stopped`, `Retry-After: 5`)
  after credentials and before admission; their in-flight tasks **drain** (whatever they still
  write can never be accepted). The native executor reuses a read for `STOP_CHECK_MS`.
- Rehearsed locally by `bench-local.sh` (see the dry-run report) and tested in
  `tests/front_door.rs`.

## Control records apart from data

With `CONTROL_BUCKET` set (`CONTROL_AWS_*`, each falling back to `OUTPUT_AWS_*`), every key with
a `_control` or `_ops` segment — the commit protocol's execution, stage, seal and fence records,
the STOP record and the ledger — lives in that bucket under the same key
(`axon_object_commit::SplitStore`), and the executors' data (parts, manifest pages, receipts)
in the exchange bucket. The native executor takes the same setting (it reads seals and STOP
there; it never writes control records), and the Workers read STOP through a `CONTROL` binding.
The hosted names are `axon-dist-bench-fixtures` (tables, read-only for executors),
`axon-dist-bench-exchange` (exchange and results; a lifecycle rule expires abandoned attempts)
and `axon-dist-bench-control`; the local dry run uses the same three names on local R2.

## Hosted mode guard

Any configuration that reaches beyond loopback endpoints and local stores is **hosted**, and every
command (`serve`, `stop`, `resume`, `status`) refuses it unless **all** of these are present:
`--allow-hosted`, `--hosted-target cloudflare|aws-vm`, `--spend-cap-usd` (default **$50**,
overridable, must be positive; it also caps the coordinator's global ledger), `--stop-owner`
(free text, recorded in `/v1/metrics` and the scorecard), `--bucket-allowlist` covering every
bucket in use, and the account id in the environment (`CLOUDFLARE_ACCOUNT_ID` /
`AWS_ACCOUNT_ID`, well-formed). A refusal lists every
missing guard and prints no secret or account id (`tests/hosted_refusal.rs`). The hosted path is
not exercised in this PR.

## Configuration (`serve`, environment)

`COORDINATOR_SECRET`, `LEAF_SHARED_SECRET` (required, distinct); `TABLES` (`name=uri,…`, the
allowlisted catalog); `OUTPUT_URI_PREFIX` (the authorized output root, shared with the
executors: results go to `<root>x/<execution>/`, the STOP record to `<root>_ops/stop.json`) and
`OUTPUT_AWS_*`; the table store (`AWS_*` read-only, or `ENABLE_TEST_LOCAL_STORE=1` +
`TABLE_LOCAL_STORE_ROOT` locally); `LEAF_ENDPOINTS`, `NATIVE_ENDPOINTS`, `LEAF_CONCURRENCY`,
`NATIVE_CONCURRENCY`; `PRICING_CONFIG`, `SPEND_GUARD_CONFIG`; `MAX_CONCURRENT_EXECUTIONS` (4),
`MAX_QUEUED_EXECUTIONS` (8), `QUEUE_WAIT_MS` (30000), `MAX_PLANNING` (4), `RETRY_AFTER_SECS` (2),
`STOP_POLL_MS` (500), `MAX_TASKS_IN_FLIGHT` (8), `MAX_NATIVE_TASKS_IN_FLIGHT` (4),
`LEAF_MAX_BUFFERED_BYTES` (16 MiB: the leaf floor), `TARGET_TASK_BYTES` (32 MiB),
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
- Images: `Dockerfile` (coordinator) and `../native-executor/Dockerfile`, base images pinned by
  digest, non-root users, no secret baked in (`tests/hosted_config.rs`). They are **never built
  on the deploying machine**: `.github/workflows/dist-exec-images.yml` builds both on a pushed
  `dist-images/*` tag (ubuntu-24.04 x64, buildx `--platform linux/amd64`) and pushes
  `ghcr.io/daxis-io/axon-{native-executor,front-door}:<sha>` with the built-in `GITHUB_TOKEN`
  (no Cloudflare credential in GitHub); `scripts/publish-images-to-cloudflare.sh` (guarded)
  copies each **by digest** to `registry.cloudflare.com/<account>/…:<tag>` with `crane`,
  verifies the digest and writes a receipt; the hosted config's `image =` values are the
  receipt's registry references (`tests/images.rs` lints the workflow and the script).

## Limits

- One coordinator instance: its admission is global only while there is one
  (`max_instances = 1`); the ledger is durable and shared regardless.
- Planning runs before admission, bounded by `MAX_PLANNING`; it reads the Delta log and footers
  (billable GETs) even for a query the budget then refuses.
- The estimate model is linear and its throughput inputs are assumptions; the scorecard measures
  the same lines so the model can be recalibrated.
- STOP cancels at the next poll (`STOP_POLL_MS`); a publication already decided completes.
