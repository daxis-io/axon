# Strict-private hosted M3 (opt-in)

`wrangler.private.toml` (door) and `../../scan-leaf-worker/wrangler.private.toml` (scan Worker) are
the private variant of the hosted shape. Placeholders only; nothing here is deployed. The guarded
hosted entry (`src/index.js`, `wrangler.hosted.toml`) is unchanged.

## Shape

- No `workers.dev`, no preview URLs, no route, zone or custom domain on either Worker.
- Scan Worker -> door: the existing named `StopStatus` entrypoint over the `STOP_STATUS` service
  binding (204 running, 423 stopped, 503 unknown). Unchanged.
- Coordinator container -> scan Worker and native executor: `src/index.private.js` registers two
  fixed outbound HTTP intercepts (`ctx.container.interceptOutboundHttp`, before every coordinator
  start) for the virtual hosts `axon-leaf.internal` and `axon-native.internal`. The coordinator is
  started with `LEAF_ENDPOINTS=http://axon-leaf.internal` and `NATIVE_ENDPOINTS=http://axon-native.internal`
  regardless of any var. Each host maps to one `WorkerEntrypoint` (`LeafOutbound`, `NativeOutbound`):
  - `LeafOutbound` -> the `LEAF` service binding (the scan Worker, default entrypoint);
  - `NativeOutbound` -> the door's existing `/native` route (leaf secret, hosted gate, one
    `NativeExecutor` DO).
  Relayed (exactly what `leaf-client` sends, nothing else; anything else is refused before any binding or DO):
  | Target | Method + path |
  |---|---|
  | leaf | `POST /scan`, `POST /v3/tasks`, `POST /v3/count` |
  | native | `POST /scan`, `POST /v3/tasks` |
  | native liveness | `GET /healthz`: after the leaf secret and the private gate, answered `ok` by the Worker. No DO, no container. |
  Nothing is injected: the caller's `x-leaf-shared-secret` is checked by the scan Worker / `/native` route as before.
  Containers still have `enableInternet: true` for R2 (S3 API); only these two hostnames are intercepted.
- The private door has no client-facing `/native` or `/native/healthz`: both answer 404 before any secret check or
  Durable Object lookup. Only `NativeOutbound` reaches the `/native` route. The default entry's `/native` is unchanged.
- Fail closed (503, no container start, no relay): hosted authorization missing, `PRIVATE_M3 != "1"`, no
  `LEAF` binding, an invalid tier/catalog (`TABLE_URI_PREFIX` a tier prefix under a bucket that holds
  every `TABLES_CATALOG` table; `OUTPUT_URI_PREFIX` prefix-shaped) or capacity (`NATIVE_INSTANCES` 1..16,
  `NATIVE_MAX_CONCURRENT_SCANS` 1..64, `NATIVE_MAX_QUEUED_TASKS` 0..1024, each canonical ASCII decimal: no sign,
  whitespace, exponent, fraction or leading zero), no intercept API or entrypoint, or
  an intercept registration error. Both intercepts are registered before any start; a failure after the
  first leaves nothing started and a retry registers both again (registering replaces). Overlapping cold
  coordinator requests share one prepare-then-start (DO interleaving is at awaits); a refusal is shared.
  The config lint checks `NATIVE_INSTANCES` = native `max_instances`, coordinator `max_instances = 1`
  and one tier prefix for both Workers.
- Real-port readiness (private door only; `src/private.js` `PRIVATE_READINESS`, gate in `src/readiness.js`):
  `ctx.container.start()` returns before the process listens, and `running` is true from the start. A container
  is dispatched to only through a live generation: intercepts registered, then the one start, then `GET /healthz`
  on its own port (coordinator `8090`, native `8080`) answers 2xx. Provisional budget: 10 s per role. Each caller
  has one absolute cutoff (arrival + 10 s) covering setup, health, any teardown wait and the final synchronous
  check before dispatch. Each health attempt is bounded (2 s) and aborted when its generation retires; a late
  answer from an aborted attempt is never accepted. The two roles are called in series on one request
  (2 x 10 s within the 60 s W1 operator budget); no cross-role deadline is used.
- Provider setup mutations (intercepts, start, inactivity) run through one serial queue. A pending mutation fences
  the next generation: nothing registers or starts behind it, and an abandoned generation's queued work is skipped.
  Destroy is not queued behind setup, so a hung setup call cannot keep a started container running.
- Retirement is fenced: the generation is ineligible from the moment retirement begins. It waits for every
  dispatched forward on that generation to settle, then destroys, then waits for `running` to clear. A failed
  destroy leaves the container retiring and the next caller retries it; a destroy that never settles keeps every
  caller at the typed 503. A re-probe failure after a port error retires the generation the same way.
- Cancellation: a caller's abort is honoured only before dispatch (499, nothing sent). After dispatch the
  application request is never aborted, replayed or reconciled here, its response or error is surfaced as before,
  and the caller's abort does not invalidate readiness or retire the container. The shared probe is never aborted
  by one caller's cancellation.
- The idle alarm defers while any caller is admitted or a setup runs. Overlapping cold callers and callers after a
  restart share one start. The public/default entry has no readiness and is unchanged. Worker `/healthz` never
  starts or probes a container.

- Operator: `tools/private-bridge` (`wrangler dev` with `[dev] ip = "127.0.0.1"` and a `remote = true`
  service binding to the private door). It accepts loopback hosts only and forwards only the door's exact
  client pairs: `GET /healthz`, `GET /v1/metrics`, `POST /v1/estimates`, `POST /v1/queries`,
  `GET /v1/queries/<id>`, `POST /v1/queries/<id>/cancel`. It adds no credential. Authorization: the
  operator exports `COORDINATOR_SECRET` from their own secret store into one shell and sends it as
  `x-axon-coordinator-secret`; the bridge never logs headers or bodies. Redact the account id, Worker version
  ids, endpoints and secrets from anything shared; keep receipts private.

Starting the bridge (`wrangler dev` with a `remote = true` binding) creates an ephemeral, authenticated provider
preview session for the bridge's own proxy. It is distinct from the target door's ingress (which stays private)
and from the coordinator credential (which the bridge never sees or stores; the operator supplies it per request).

## Readiness diagnostics

For an authorized private reproduction, set `PRIVATE_READINESS_DIAGNOSTICS = "1"` in the door's
`[vars]` alongside `PRIVATE_M3 = "1"`. Capture the `private_readiness` Worker console events using
the run's approved log capture, then unset the diagnostic var. The default is off.

Group events by `role` and `instance`, then by `generation` and `request`. The instance value and
counters are generated in memory and reset when the gate is recreated. Request numbers are local
to each role instance. Shared setup uses the initiating request number; alarm events have no
request number. Elapsed time is measured from entry to the readiness gate. Status, when present,
is the Worker's readiness or cancellation status. Follow `stage` and `category` to identify
intercept, start, inactivity, listener, admission, final eligibility, or teardown failures.
The native role uses a preparation stage without outbound intercept registration.
Listener retries emit each observed failure category once per probe sequence. Each live gate
attempts at most 64 events per one-minute window. Warm dispatches that leave readiness intact
produce no event. Keep the capture private.

## Bootstrap, activation and teardown (runbook; nothing here is run by this PR)

All names are the campaign's own (`axon-front-door-private`, `axon-scan-leaf-private`, or a per-run
suffix). Never act on a resource whose name is not in the reserved list recorded before the run.

1. Before-inventory: record existing Workers, container applications and R2 roots. Do nothing to others.
2. Closed deploy of the door: no `ALLOW_HOSTED`, no `PRIVATE_M3`. Install ONLY the coordinator probe secret
   (`COORDINATOR_SECRET`, by name; no leaf, R2 or control keys). With both compute flags closed, an
   unauthenticated `POST /v1/queries` is 401 and an authenticated one is 503 `hosted_not_authorized` from the
   Worker (check them separately); no DO, container or R2 call; zero instances.
   The `LEAF` and `STOP_STATUS` bindings reference each other, and a binding to a missing Worker is expected
   to be rejected at deploy. UNVERIFIED: Plan A is to deploy an inert, binding-free stub Worker named
   `axon-scan-leaf-private` first, then the closed door, then the real scan Worker over the stub. If the provider
   rejects Plan A or the later overwrite, stop and report; do not widen ingress to work around it.
   Before starting the bridge: with a read-only account call, verify the intended authorized account already has
   its approved `workers.dev` subdomain; abort if absent, because Wrangler could otherwise offer to register one
   (an account change). This PR changes no subdomain.
3. Validation while closed (no compute): `wrangler deploy --dry-run` of both configs with the exact bytes;
   inventory shows `workers_dev`/preview URLs disabled, no routes or domains, zero container instances,
   bindings exactly `LEAF` (door) and `STOP_STATUS` -> `StopStatus` (scan Worker); probe through the bridge:
   `GET /healthz` is `ok`, `POST /v1/queries` is 503 `hosted_not_authorized`.
4. Activation, by one redeploy of the door with `ALLOW_HOSTED=1`, `PRIVATE_M3=1` and the secrets installed
   first (secrets by name only). Re-check inventory after. A partial failure at any step: set STOP for the run's
   root, redeploy the door closed (remove `ALLOW_HOSTED`/`PRIVATE_M3`), and verify zero instances before retrying.
5. Teardown: (a) set STOP; (b) drain: the idle timeout is 60 s, wait for zero instances of both container
   applications and no in-flight executions; (c) close the guard; (d) detach in this order: redeploy the door
   without the `LEAF` binding, redeploy the scan Worker without `STOP_STATUS`; (e) delete the door, then the
   scan Worker, then the container applications, each by exact reserved name after re-listing it. R2 data is a
   separate, explicitly authorized step. UNVERIFIED: whether a Worker referenced by a service binding, or a
   container application with a stale image, deletes cleanly; the order above is chosen to avoid both.

## Offline COUNT marker settlement

The unregistered lifecycle Durable Object has a read-only marker adapter seam. Its trusted binding pins
the coordinator role, physical scope, R2 root, execution and non-reused owner. Create reconciliation
requires the exact `RunningMarkerV1` bytes and active slot. Remove reconciliation requires a prior
trusted pin of those bytes under the active owner, a matching `released:<owner>` slot, and definitive
absence at the same owner-specific marker key. Both current observations must be coherent. Reconciliation
records the observed state for the named intent. It cannot identify which dispatch caused the state.

The Workerd test adapter uses local R2 with fixture-only writers and checks a revision guard spanning
the pair of reads. A separate fixture bucket holds the prior pin copied from the live marker while its
slot is held. This model covers owner-specific markers for one pinned execution without external or
legacy writers. A live adapter needs to establish equivalent coherence and pin provenance across every
writer before it can be used. Plain per-key reads are insufficient. The production marker adapter stays
unset.

## Gates

Local (this PR): `node --test` in `front-door/worker` (mocks plus pinned workerd via Miniflare for the
service-binding path), `wrangler deploy --dry-run` of the door and bridge configs, Rust config lint
(`cargo test -p axon-front-door --test hosted_config`, in CI).

Registration is a direct Durable Object `ctx.container.interceptOutboundHttp` with named `WorkerEntrypoint`
exports from `ctx.exports`. Axon uses no Container SDK, so no `ContainerProxy` export applies (source and docs
trace 1ceedecb confirms).

Provider (NOT proven; needed before any launch): (1) real plain-HTTP interception of the synthetic hosts on port 80
with `enableInternet: true`, resolved by the Rust coordinator's HTTP client; (2) Plan A for the circular bindings;
(3) request bodies and headers survive the intercept for `/v3/tasks`; (4) startup and restart: `container.running` is true from `start()`, before
the process listens; readiness is gated on a real-port `GET /healthz` probe, and that probe's success on the live
coordinator and native ports, the start-to-listen interval, and intercept re-registration on every start are NOT proven
against the provider (local tests use mocks only); (5) `wrangler dev` remote service binding to a Worker with no public ingress; (6) private STOP, caps, binding
and teardown end to end.

### Supervised COUNT receiver startup

`createCountReceiverSupervisorLauncher({ liveHandle })` is an unwired owner-side
entry point. Its `start(ctx, env, launch, rawProfile)` consumes a one-shot
`Blob` of raw bytes supplied by the trusted coordinator owner. The launcher
checks the 65,536-byte limit and the SHA-256 pin before registration or start.
From those same authenticated bytes, it checks `readiness.launch_id` and
`readiness.bearer_sha256` against the launch and the SHA-256 of the exact
readiness stdin. The top-level `bearer_sha256` is the separate query credential
digest. The receiver still validates the full profile and scope.
[Guest profile and readiness schema](https://github.com/daxis-io/axon/blob/2571a130c2fef8d4e9f72080570bbd172876ae39/dist-exec/crates/orders-revenue/src/handoff.rs#L49-L70)

`launch.port` selects the supervisor's loopback forwarder. The receiver binds
`127.0.0.1` on the authenticated profile's `port`. This opt-in requires a
nonzero receiver port distinct from the forwarder port so it can match the
helper's reported receiver address exactly.
[Supervisor forwarder and receiver startup](https://github.com/daxis-io/axon/blob/2571a130c2fef8d4e9f72080570bbd172876ae39/dist-exec/crates/orders-revenue/src/bin/count_receiver_supervisor.rs#L395-L405)
[Receiver bind](https://github.com/daxis-io/axon/blob/2571a130c2fef8d4e9f72080570bbd172876ae39/dist-exec/crates/orders-revenue/src/handoff.rs#L916-L920)

The start uses the role's existing intercepts and disables Internet access.
The profile and readiness bearer go only to separate invocations of
`/usr/local/bin/axon-count-receiver-exec` through stdin. The trusted receiver
runtime environment can carry the existing leaf and dispatch service
credentials through the guest's constrained allowlist.
[Guest receiver environment](https://github.com/daxis-io/axon/blob/2571a130c2fef8d4e9f72080570bbd172876ae39/dist-exec/crates/orders-revenue/src/guest/protocol.rs#L24-L39)

The supervisor's readiness helper returns one startup boot ID. It replies
`ALREADY_READY` on later calls. The supervised launcher returns the startup
boot ID to its owner and exposes `busy()` for the owner to fence handle changes.
Recurring readiness requires a separately qualified private transport to the
receiver. The Workerd test uses a simulated Container handle and checks the
private API contract, including failure and outstanding-call behavior.

The caller's deadline covers digest verification, start, inspections and both
execs. A timeout burns the launch ID and holds the fence until the outstanding
provider promises settle. A rejected exec or exit promise can leave guest state
unknown. The role bootstrap keeps the spent handle single-use, even when the
provider later reports it stopped and the owner supplies a fresh launch ID.
The launcher never retries a delivery or invokes provider destruction. In particular, an
exec can start before the supervisor has bound its control socket. That
refusal ends this attempt under the same one-shot rule.

The owner must exclusively control the lifetime of the handle during this
sequence and must never restore a superseded handle. [Cloudflare's Container API](https://developers.cloudflare.com/containers/api/durable-object-container/#exec)
exposes point-in-time inspection and exec on a handle. A deployment must
establish that inspection and exec address the same VM generation during
startup or supply a provider primitive that enforces it. The image digest,
supervisor startup and stdin/exit behavior still require proof on the real
provider.

For a restart-safe activation fence, the unwired
`createDurableCountReceiverSupervisorLauncher(ctx, { liveHandle })` binds to
the trusted, named SQLite-backed Durable Object that owns the Container. Call
`start(env, launch, rawProfile)` with the coordinator authority pin matching
the owner's name. After authenticating the profile, the launcher uses one
`transactionSync` to insert the owner's single activation claim if absent.
It awaits `storage.sync()` before the first provider effect. A sync failure
before durability therefore cannot have caused provider work. The outer
deadline can refuse the caller while the acknowledgment is still pending.
After a successful sync acknowledgment the continuation rechecks both the
deadline and ownership before entering the Container bootstrap. The claim
contains the owner ID and name, coordinator role, exact image pin, launch ID,
and profile digest. [Durable Object storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/#sync)

Any existing claim closes startup for that owner, even after success, a lost
acknowledgment, or an ambiguous provider result. A committed claim can fence
startup indefinitely even when the attempt made zero provider calls. A
recreated object refuses both the recorded launch and a replacement without
probing or mutating the Container. The boot ID is returned only to the original
successful call. The durable claim certifies that activation was reserved,
while VM generation and recoverable readiness require independent evidence.

An integration must route all supervised activations for a given Container
to its same stable owner and storage from the first launch, and use the
durable entry point exclusively. The ordinary coordinator's start journal
serves routing and warm recovery. COUNT lifecycle authority serves STOP and
write admission. This claim serves startup only. Replacement requires a
separately verified retirement contract. The local test restarts pinned
Workerd against the same SQLite storage and uses a simulated Container API.
