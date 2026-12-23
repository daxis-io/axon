# Ballista job authority

Bind only the five private entrypoints. No other Worker may bind the
authority's Durable Object. The Worker carrying these entrypoints owns
`AUTHORITY`, `SCAN`, the R2 bindings `METADATA` and `RESULTS`, and the
`LEAF_SHARED_SECRET`. Its default HTTP handler returns 404.

| Entrypoint | Caller | Operations |
| --- | --- | --- |
| GuestGate | Query container | Bound job routes below |
| Operator | Verified operator | open, stop, overview |
| Runner | Trusted launcher | submit, launch, status, cancel, fail, overview |
| ResultReader | Download service | describe, read |
| StopStatus | Scan Worker | GET https://stop.internal/v1/status |

A new authority starts closed. Reservations are permanent. The Runner gets a
token on the first successful submission, binds the guest to its job and boot ID,
and owns physical shutdown. It calls `confirmStopped` only when the container
cannot run that job again. The slot reopens on confirmation or at deadline plus
two minutes. Two unconfirmed jobs block admission. Use schema version 3 storage
for this revision. Earlier draft stores are refused because their jobs have
different spend limits.

## Guest routes

Set `TABLE_ROOTS` to a JSON map of one to eight table names to root URLs,
as in [the gate example](config/wrangler.gate.example.json). Use the scan
Worker's exact `TABLE_URI_PREFIX` in the gate and bind `METADATA` to that
bucket. CI checks the two example prefixes and the example bucket name.
The gate checks each root before bind and before spending a unit. Use
lowercase `s3://` or `r2://`, a bare bucket and a trailing slash. Roots must
be strictly below the prefix and disjoint after decoding path segments once.
Invalid configuration returns `503 invalid_config`.

All jobs in this deployment share these roots. **Before admitting a second
tenant, store the authorized roots with each job at admission.**

Send `x-axon-job`, `x-axon-attempt` and `x-axon-boot` on every request.

- `POST /v1/bind` takes an empty body. Success returns `ok: true`, the
  authority's `now` and `deadline` in Unix milliseconds, the job's own
  `limits` and the gate's `roots` map. Use `deadline - now` for remaining
  time. A same-boot retry refreshes `now` and preserves the deadline and
  limits. A refusal returns only an error code.
- `POST /v1/scan-stream` accepts up to 1 MiB of opaque bytes. The gate supplies
  the leaf secret. The upstream status, content type and stream are preserved.
  Upstream replies carry `x-axon-debited: 1`, including a busy reply from the
  scan Worker.
- `GET /v1/metadata/object?key=...` reads a file below a listed root.
  Use object keys such as `tiny/fact/part.parquet`. Delta-log files may be
  read whole or in a closed range up to 8 MiB. Other files require a closed
  range of at most 1 MiB.
  An unsatisfiable range returns a final HTTP 400.
- `GET /v1/metadata/list?prefix=...` accepts only a listed root's exact
  `_delta_log/` folder (for example `tiny/dim/_delta_log/`). It lists at most 1,000
  direct objects in an `objects` array with `key`, `size`, and ISO-8601
  `uploaded`. Pass an optional
  `cursor` from the previous page.
- `PUT /v1/parts/<number>` accepts up to 8 MiB with the `x-axon-sha256` header.
  A paid unit covers a create-only PUT and at most one read-back. The gate
  checks the attempt again before a read-back and before recording.
- `POST /v1/publish` takes JSON `{ count, totalBytes }` and `POST /v1/fail`
  takes JSON `{ reason }`.

A gate-generated `503 busy` spends nothing. A `409` carries a final authority
refusal. A send with an uncertain reply yields `502 upstream_unavailable`;
retrying spends another unit. The durable debit is the send authorization
boundary. A send already authorized can reach its provider after concurrent
STOP. Recording and publication are fenced separately.

The caps are two simultaneous uploads and two result reads per Worker instance.
Slots expire 60 seconds after admission. A timed-out PUT keeps its slot until
expiry. The Worker ends the logical upload at expiry and retains no request
buffers in the slot pool. A late PUT remains create-only.
The download service maps the reader's RPC `busy` to HTTP 503 and supplies
verified owner identity. Publishing freezes a manifest of 1 to 128 parts.
Each job can spend 256 scan, 512 metadata and 160 upload units.

## STOP and hosted dependencies

Set `STOP_ROOT` to the scan Worker's exact output root. StopStatus checks the
authority on each call, fails closed after 750 ms, and returns no-store.
An unbound or finished job returns 423. A scan carries no job identity on its
STOP checks, so a leftover scan can resume reads under a successor until the
old scan's 120-second lease ends. It uses its original paid and capped reads.

Join this Worker only after #355 enforces 256 R2 GET attempts per scan,
including failures. Check STOP at admission, before the first read, before a
read once 10 seconds have elapsed since the last check started, and before
success. Cap the whole scan at 16 checks and fail closed on exhaustion.
Cloudflare limits each incoming request to 32 Worker invocations through
service bindings. A running scan may start reads for up to 10 seconds after
STOP. This suite models that cadence with a fake scan Worker. Rerun #363
against the resulting real Worker.

For the first hosted deployment, provision the gate and authority privately
before binding the scan Worker's STOP target. Bind that scan deployment to
the gate only after both sides exist, then verify the pair fail closed before
opening the authority. Use a Worker compatibility date of at least
2026-11-17 or `enable_request_signal` for disconnect signaling.

The host treats `409` as final, backs off from debited `503 busy` with at most
four tries per scan, and may retry `502` or a lost connection against the job
budget. An unmarked gate `503 busy` has spent no unit.

## Runner lifecycle

Keep `JOB_RUNNERS` (one container-enabled Durable Object per job) and
`RUNNER_RECONCILER` (one alarm-only Durable Object) internal. The Runner
entrypoint journals an admission epoch and arms reconciliation before asking
the authority to submit, so an admitted job can be found even when the reply
and token are lost. An empty authority snapshot fences the observed epochs.
The reconciler disarms only if its epoch still matches that snapshot. A caller
can retry an overtaken admission with the same client key.

After a successful first submission the trusted launcher calls
`launch(job, token, sql, tables)`. The table argument is a map from table name
to a pinned nonnegative version (number or decimal string). Configure an
image named `guest` under the Durable Object scheduling policy and bind
`GUEST_GATE` to the private GuestGate entrypoint. The container uses the
standard-1 profile, Internet disabled, and a single outbound intercept at
`gate.internal`. The guest receives `BALLISTA_JOB`, `BALLISTA_ATTEMPT`,
`BALLISTA_SQL`, `BALLISTA_TABLES`, `BALLISTA_GATE` and
`BALLISTA_REMAINING_MS`. The Runner persists only the launch phase, job id
and deadline. The guest creates and binds its own boot id.

A durably synced starting mark is irreversible. The Runner rechecks the
authority after saving it and invokes start without another await. A restart
reattaches monitoring and restores the inactivity timeout. The Runner
polls every 10 seconds and attempts destroy by deadline plus 60 seconds even
when authority lookup fails. It durably seals the job before checking for
absence. Only the per-job Runner object can confirm a stop, after checking
the runtime running flag following destroy. A failed, hung or ambiguous
destroy remains retryable. The reconciler waits for the 30-second launch
window to close before sealing an unclaimed job, since an operator may
still hold the original launch token. The window includes cold startup
and guest bind. The internal authority's raw `submit` is for local fixtures.

If monitoring rejects without a numeric integer exit code, the Runner
seals and syncs the job, then resets itself with cleanup already scheduled.
This matters because Workerd clears its local running flag on a monitor
error and skips the destroy request when that flag is false. The replacement
Runner uses a fresh container observation before it can confirm.
[Workerd container implementation](https://github.com/cloudflare/workerd/blob/main/src/workerd/api/container.c%2B%2B)

At slot reopen (deadline plus 120 seconds), the per-job cleanup backs off to
once per minute and continues until confirmed. The reconciler also backs off
when only overdue jobs remain. Operator `overview.stuckJobs` lists the IDs
still unconfirmed at that point and can drive an alert. It contains no
attempt tokens.

The durable recheck is the start authorization boundary. STOP can commit
while the recheck reply is in transit, and a provider can acknowledge a start
before readiness. The gate fences the guest and the Runner reacts to the
next alarm or status observation. The fake tests cover those races locally.

**Keep hosted runs blocked until the guest exit timer and exit on refused
bind are merged and tested, and Stage C and PR 4c pass.** Three unproven
assumptions depend on the guest exiting by deadline plus 30 seconds if
the Runner loses track of a container. A replacement must see a survivor,
an in-flight start must never appear after observed absence, and a replaced
Runner must never start after sealing. The fourth assumption concerns alarm
delivery before the inactivity timeout. A late alarm can fail a healthy job.
Include a restart during startup in the hosted trial and check Cloudflare's
container list after every job. A stray container after confirmation is
invisible to `stuckJobs`.

## Cost gate

`config/wrangler.gate.example.json` and `config/wrangler.scan.example.json`
are non-deployed examples with a placeholder metadata bucket and no entrypoints.
The price test reads their CPU limits, 1,000 ms for the gate and 30,000 ms for
the scan Worker, and the scan caps. The scan PR must adopt the corresponding
settings before hosted use.

The price test requires 415,829 micro-dollars ($0.415829) with the Runner enabled,
up from 413,306 micro-dollars for the gate alone. The delta adds 96 job
polls and 102 reconciliation passes, their modeled requests and SQLite
rows, and the reconciler duration at public marginal rates. The job reservation is 500,000
micro-dollars ($0.50). The model includes a standard-1 container for up to
1,020 seconds, Standard R2, and one month of result retention. It prices all
modeled CPU, including STOP. Before approval, verify that result deletion fits
the priced month, a full scan fits in 30 seconds of CPU, and a full upload
fits the one-second limit.

This is a reservation, not a guaranteed maximum bill. Cloudflare applies
CPU limits approximately. Invalid traffic, download traffic, account rounding,
retention past the priced month, and cleanup past the modeled lifetime can
add costs. Set the
account Workers spending limit before the pilot.

Run `npm ci --ignore-scripts --no-audit --no-fund`, `npm run lint`, and
`npm test` in this directory. Tests use loopback Workerd, local R2 and SQLite,
a full named case manifest, and 37 guard mutations.
