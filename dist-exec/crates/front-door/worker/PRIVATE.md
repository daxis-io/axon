# Strict-private hosted M3 (opt-in)

`wrangler.private.toml` (door) and `../../scan-leaf-worker/wrangler.private.toml` (scan Worker) are
the private variant of the hosted shape. Placeholders only; nothing here is deployed. The guarded
hosted entry (`src/index.js`, `wrangler.hosted.toml`) is unchanged.

## Shape

- No `workers.dev`, no preview URLs, no route, zone or custom domain on either Worker.
- Scan Worker -> door: the existing named `StopStatus` entrypoint over the `STOP_STATUS` service
  binding (204 running, 423 stopped, 503 unknown). Unchanged.
- Coordinator container -> scan Worker and native executor: the coordinator Durable Object registers two
  fixed outbound HTTP intercepts (`ctx.container.interceptOutboundHttp`, before every coordinator
  start) for the virtual hosts `axon-leaf.internal` and `axon-native.internal`. The coordinator is
  started with `LEAF_ENDPOINTS=http://axon-leaf.internal` and `NATIVE_ENDPOINTS=http://axon-native.internal`
  regardless of any var. Each host maps to one `WorkerEntrypoint` (`LeafOutbound`, `NativeOutbound`):
  - `LeafOutbound` -> the `LEAF` service binding (the scan Worker, default entrypoint);
  - `NativeOutbound` -> the door's existing `/native` route (leaf secret, hosted gate, one
    `NativeExecutor` DO).
  The adapters accept the following requests:
  | Target | Method + path |
  |---|---|
  | leaf | `POST /scan`, `POST /v3/tasks`, `POST /v3/count` |
  | native | `POST /scan`, `POST /v3/tasks` |
  | native liveness | `GET /healthz` on `axon-native.internal` checks the leaf secret first, then the private gate, and returns `ok` at the adapter. |
  `POST /scan` and `POST /v3/tasks` accept JSON with optional media type parameters and a 16 MiB body
  limit. They accept no query string and forward only `content-type` and the caller's `x-leaf-shared-secret`.
  The adapters check the credential before reading the body, and the executor routes check it again.
  The private COUNT hop passes the query, caller headers and body through to its LEAF binding,
  which handles COUNT authentication. The private task and COUNT hops use manual redirect handling
  and return 502 `task_redirect` on a 3xx. Other responses pass through with their status, headers
  and body. A 3xx coordinator port response returns 502 `container_redirect`.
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
  is dispatched to only through a live generation. For a cold start, intercepts are registered, then the
  container starts, then `GET /healthz` on its own port (coordinator `8090`, native `8080`) answers 2xx.
  Provisional budget: 10 s per role. Each caller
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
- The idle alarm defers while any caller is admitted or a setup runs. Once the container has stopped
  and there is no pending destroy, an idle alarm settles without a probe or start. An alarm that
  initiates adoption of a running coordinator awaits the setup result. The private door's own
  `/healthz` returns Worker liveness before authorization. Readiness probes use the actual Container
  ports, where both Rust servers answer `GET /healthz` without executor credentials.
- The regular private coordinator arms a durable cleanup alarm and flushes a `pending` record before starting.
  After inactivity setup and the health probe, it publishes the non-secret routing fingerprint using
  [synchronous SQLite KV](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/#synchronous-kv-api)
  before the setup cutoff. Cloudflare's output gate holds outgoing I/O through persistence.
  After Durable Object replacement, the running coordinator is re-probed and serves new work only
  with a matching committed record and the required
  bindings and intercept API. A missing, pending or mismatched record gives 503 `container_config_stale`.
  Authenticated execution status and cancel can still reach the healthy warm coordinator. A replacement
  Durable Object reapplies the configured inactivity timeout when a request or alarm finds a running
  coordinator. The provider measures inactivity of the Durable Object. New work requires successful
  timeout setup on the replacement. If it cannot install the timeout, the idle alarm falls back to
  retirement after current leases drain. A failed or timed-out cleanup throws a fixed error so the
  provider can retry and expose failures. A pending destroy fences a new start in that Durable Object.
  See the [Container API](https://developers.cloudflare.com/containers/api/durable-object-container/#setinactivitytimeout)
  and [Durable Object alarm retries](https://developers.cloudflare.com/durable-objects/api/alarms/#alarm).

## Rust task wire contract

The [coordinator deployment code][deploy] gives the regular leaf and native pools the same leaf
secret. With the private Worker's fixed bare origins, [LeafClient endpoint construction][endpoints]
rejects URL credentials, queries and fragments and builds `POST /scan` for v1/v2 or
`POST /v3/tasks` for v3. The [scan sender][scan-sender] and the ordinary branch of the
[v3 sender][v3-sender] serialize the request with `reqwest::RequestBuilder::json` and set
`x-leaf-shared-secret`. [The COUNT constructor][count-constructor] selects `/v3/count` and the
v3 sender's signed header branch. All share the [HTTP client's `Policy::none()`][redirect-policy].
The separate [COUNT loopback HTTP forwarder][count-loopback] also sets `Policy::none()`.

The [scan Worker route and auth][leaf-route], [native scan][native-scan], and
[native v3 handler][native-v3] admit these POSTs and decode bounded UTF-8 JSON after authorization.
The scan Worker enforces its [1 MiB cap][leaf-cap] on [declared and streamed bytes][leaf-body].
Native's [default cap][native-cap] is also 1 MiB and the private Worker uses that default. The
16 MiB relay ceiling applies to ordinary scans and tasks.

- [`fixture_matches_direct_execution_and_protocol_errors`][scan-test] executes a v1 fixture
  through the actual Rust client and native HTTP server. [`exports_answer_with_the_receipt_reference_only`][v3-test]
  exercises v3 against the same server and validates the receipt and metrics.
- [`pure::review_tests::request_limits_and_config_are_checked`][leaf-test] exercises scan Worker
  limit helpers. [`oversized_declared_body_is_rejected_without_waiting_for_body`][declared-test]
  and [`chunked_body_over_limit_returns_413`][streamed-test] cover the native HTTP body limits.
- Sender shape comes from the pinned Rust builders. The private Worker tests exercise request
  filtering and response handling, including the COUNT round trip through a named binding in
  pinned workerd. Live Cloudflare interception, timeout and alarm recovery require provider
  qualification.

[deploy]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/front-door/src/deploy.rs#L481-L511
[endpoints]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/leaf-client/src/lib.rs#L150-L177
[scan-sender]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/leaf-client/src/lib.rs#L572-L585
[v3-sender]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/leaf-client/src/lib.rs#L512-L542
[count-constructor]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/leaf-client/src/lib.rs#L99-L128
[redirect-policy]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/leaf-client/src/lib.rs#L179-L186
[count-loopback]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/count-loopback/src/main.rs#L53-L58
[leaf-route]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/scan-leaf-worker/src/lib.rs#L233-L264
[leaf-cap]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/scan-leaf-worker/src/lib.rs#L32
[leaf-body]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/scan-leaf-worker/src/lib.rs#L351-L378
[native-cap]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/src/lib.rs#L125
[native-scan]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/src/lib.rs#L513-L583
[native-v3]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/src/lib.rs#L637-L705
[scan-test]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/tests/protocol.rs#L79-L97
[v3-test]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/tests/v3.rs#L122-L153
[leaf-test]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/scan-leaf-worker/src/pure.rs#L399-L410
[declared-test]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/tests/protocol.rs#L214
[streamed-test]: https://github.com/daxis-io/axon/blob/9fa32fbf28abbaea95becc775453d578b508c29b/dist-exec/crates/native-executor/tests/protocol.rs#L614

## Operator access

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

For a private Worker version cutover or rollback, keep STOP set while verifying quiescence and empty
coordinator and native Container instance lists. Deploy the pinned Worker version at 100% using
`wrangler versions deploy <VERSION_ID>@100% --durable-objects-code-update-mode immediate`.
Keep the command and successful response as evidence of the update mode. Before clearing STOP, check
`wrangler deployments status` for the pinned version at 100% and verify both instance lists are still empty.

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

## Bounded private W2 export profile

The private Door has a separate one-shot profile for a snapshot-0, single-partition
Parquet export. It is off by default. The profile uses the existing private Worker,
coordinator image and Leaf binding. It routes through a dedicated `private-export`
coordinator Durable Object name and requires a fresh namespace and an exclusive
output prefix for each independently approved launch. Reusing the namespace
retains the spent launch. The Door requires `PRIVATE_EXPORT_BOUND = "1"`,
`PRIVATE_EXPORT_EXECUTION_ID`, and a 13-digit `PRIVATE_EXPORT_DEADLINE_MS` no more than
900 seconds ahead. The local bridge accepts the authenticated receipt and STOP
routes only when its own `PRIVATE_EXPORT_BOUND` is set. This profile does not arm
the retained W2 packet.

The coordinator DO commits its one launch reservation before registering either
intercept or calling start, including for an estimate or metrics. It permits at
most one estimate, one submit, eight metrics requests, eight status requests, and
one cancel. The submit slot is charged before readiness. A request whose
deadline expires during readiness can use that slot without forwarding to the
coordinator. Shared coordinator forwards use manual redirect handling. A 3xx returns
502 `container_redirect` and keeps the charged slot. A forwarded submit reaches the same coordinator and persisted
execution record directly so the Worker can refuse warm submissions even if
it could serve a cached reply. The coordinator rejects native placement in the
estimate and before query admission. Its W2 process has no native client or
native outbound route.

The private Door freezes an absolute work deadline before readiness. It takes
the earliest of the Worker arrival time plus the requested duration, any caller
absolute deadline, and 60 seconds before the launch deadline. A valid absolute
deadline can stand in for the duration, subject to the profile's 600-second
maximum. A request with neither deadline is refused. The Door checks the
endpoint again immediately before forwarding. The coordinator independently
caps the endpoint at the launch's work cutoff and carries it through queueing,
planning and the execution record. The commit protocol checks that record's
deadline before starting a stage-seal create and before each new publication
CAS. Its 1,000 ms clock-skew margin closes both gates early. The seal create
runs under the export deadline guard, and its immutable-create helper retries
ambiguous writes without a new clock check per retry. A conditional write
already dispatched can settle late.

The two outbound intercepts are the exact Leaf POST and the configured R2 S3
HTTPS origin. The fixture prefix admits reads, and exchange and control paths
are scoped to the launch's execution and exclusive output root. The Worker checks
the R2 URL derived from Host and forwards the signed request with redirects
disabled and cache bypassed. The Rust HTTP/1 client requires the runtime's CA
file, trusts that CA with hostname checking, disables proxies and redirects, and
keeps the original HTTPS request and conditional inputs. An older image refuses
the profile's serve flag. The [Cloudflare outbound contract](https://developers.cloudflare.com/containers/configuration/outbound-traffic/)
documents the CA and intercept behavior. The Worker tests exercise the HTTP
request seen by the handler. Live TLS and R2 interoperability still need a
separately authorized qualification.

### Allowances and receipts

- **Work**. Up to 4,096 admitted HTTP requests and 256 MiB of charged HTTP/1
  request bytes across coordinator Leaf and S3 calls. This includes planning,
  estimate, background STOP polling, and the query’s verification and publication writes. The debit covers
  the request body, target, all headers and a 1 KiB HTTP/1 serialization
  allowance. Nonempty S3 bodies must be fixed-length. Debits occur atomically
  before send and are kept on ambiguous outcomes. Private export disables Leaf
  resends, export task retries, object_store retries and reqwest policy retries.
- **STOP and publication fence**. The first STOP closes the work allowance. The
  separate hard S3 transport budget of 128 request attempts and 8 MiB of
  charged HTTP/1 request bytes is shared across at most three STOP deliveries,
  with at most two manual deliveries. The alarm can reconcile an unconfirmed
  delivery before teardown and keeps a delivery slot even if both manual slots
  were used. The Durable Object waits for the
  durable delivery lease to expire before redelivering an ambiguous STOP.
  A timed-out delivery can still be live, so the coordinator serializes
  operations even across overlapping HTTP deliveries. It keeps the fence
  running if its caller disconnects, verifies the STOP and running markers,
  and caches only a confirmed receipt. A failed read or ambiguous outcome keeps its debit.
  A fence acknowledgement governs future publication. Already dispatched Leaf
  work can continue until it observes STOP or reaches its own deadline.

  The 30-task test shape measures 102 commit-store operations using
  `CountingStore` over `MemoryCommitStore` (67 GET, 34 PUT, one LIST). It
  exercises one running marker, a fresh STOP, one export stage and 30 existing
  open tasks without contention. The nominal count for `N` such tasks is
  `12 + 3N` commit-store operations. The transport debits admitted S3 request
  attempts and charged bytes before sending. Contention, ambiguous writes,
  rejected creates that require a HEAD, and additional LIST pages can add
  transport requests. Available capacity depends on the actual transport
  debits. The fence can remain unconfirmed when a transport limit or the
  cleanup deadline is reached.
- **Coordinator responses and lifetime**. The coordinator caps each profile
  app response body at 1 MiB before forwarding. The 19 ordinary requests and
  at most three STOP deliveries have a combined response body ceiling of 22 MiB. Readiness
  returns a fixed short body, uses the existing 10-second setup deadline and
  250-ms probe spacing, with at most one probing sequence per forwarded
  admission round. The DO stops accepting work 60 seconds before the deadline
  and schedules STOP reconciliation then. The process exits at the fixed
  deadline and the DO uses `destroy()` independently of the fence outcome. The configured inactivity timer
  also applies. Alarm delivery, teardown and billing finalization are
  provider-controlled.
- **Attribution**. `GET /v1/private-export/receipt` returns the durable launch
  claim and `axon_w2_launch` label, STOP delivery metadata, and the final
  Cloudflare running-state observation. Only a confirmed STOP receipt retains
  the work and fence allowance readbacks durably. If no STOP reaches the
  coordinator, the absolute execution deadline still gates publication, the
  process exits at the launch deadline, and the DO attempts destruction. The
  STOP record and publication fence remain unconfirmed, including when
  inactivity is observed. An independent provider receipt must match the label to the deployed app and
  all placements, reconcile `containersUsageAdaptiveGroups.sum.txBytes` and
  allocated resources across launch through drain, and wait for billing lag.
  A missing receipt or uncertain drain keeps the provider reserve held.
  [Cloudflare usage metrics](https://developers.cloudflare.com/analytics/graphql-api/tutorials/querying-container-metrics/)

The coordinator charges its own Leaf task POSTs, S3 planning reads, exchange
verification and readback, publication and control calls, including STOP
polling and fencing. The Leaf Worker reads table metadata and Parquet ranges
through `TABLES` and writes Parquet parts, manifest pages and receipts directly
through its `OUTPUT` R2 binding. The binding grants exchange bucket access.
Leaf code scopes staging to the authorized sink. The coordinator owns the
create-only seal and competing closure tombstone in the separate control
bucket, which the Leaf has no direct binding to. The Leaf's output-binding reads
and conditional writes stay on the Leaf side. Its hosted `STOP_STATUS` service
checks the STOP object via a control-bucket HEAD in the Door Worker. Those binding
operations, the Leaf response body and reads by an independent export verifier
do not debit the coordinator's outbound request allowance.

The charged application HTTP inputs have a 264 MiB ceiling, plus the bounded
coordinator responses and readiness replies above. Cloudflare does not specify a
conversion bound from these inputs to billed `txBytes` that includes TLS and
TCP framing, retransmissions, acknowledgements of incoming data, platform
transport or teardown traffic. Its lifecycle API also supplies no billing-stop
deadline. The application envelope therefore cannot certify a provider dollar
cap. The spend ledger is an admission model and continues to apply separately
from the HTTP allowance and the provider meter.
[Cloudflare Container lifecycle API](https://developers.cloudflare.com/containers/api/durable-object-container/)
[Cloudflare Container pricing](https://developers.cloudflare.com/containers/platform/pricing/)

The profile preserves the successful export plan, Parquet, seal and typed
readback. It changes the allowed retries, startup and estimate envelope,
transport, and drain. Record startup, estimate, submit through publication,
independent readback and drain separately in any later benchmark. A native SQL
stream timing measures a different output contract. The existing offline W2
receipt remains an offline result for its original artifacts and settings.

## Pinned read dispatcher for service bindings

A trusted Worker can import `dispatchPinnedRead` from `src/pinned-dispatch.js` for a
single pre-admitted, authenticated read. It is an opt-in adapter with no public route,
deployment change or implicit fallback to the native door. See
`test/pinned-dispatch.test.mjs` for an executable host example.
The experimental [query Worker](QUERY.md) is one executor for it.

* Pass a catalog Durable Object namespace, the tenant-scoped `catalogName` derived
  from authenticated server state, a private `executor` service binding and a signal
  covering client cancellation and the host deadline. Supply trusted callbacks. Never
  take the binding, namespace key, grant or callbacks from a query body.
* `begin(stub, signal)` must check current authorization and return an immutable
  grant with `ok: true` bound to the principal, tenant, table, version, digest and
  policy epoch. The dispatcher opens a private POST to `/pipeline` only then.
* `prepare(grant, signal)` verifies the pinned snapshot, scopes access to authorized
  objects and returns the bounded JSON envelope. Its work overlaps executor startup.
  The executor must await the complete body before accessing any tenant data.
  Limit staged inputs before allocating them. The dispatcher checks the encoded
  request and streamed JSON reply against independent 256 KiB transport caps.
* `verify(reply, grant, signal)` checks scope, snapshot and result integrity and
  returns `{ ok: true, value }`. Callbacks must keep the result private until
  `dispatchPinnedRead` resolves. `finish(stub, grant, signal)` must reauthorize from
  current policy and confirm the exact original pin and epoch, returning literal
  `true` only on success. Honor cancellation in every callback.

Both catalog calls use the same stub. Nothing is memoized between dispatches.
A revoked grant, failed validation, disconnect or cancellation fails the read.
The dispatcher never reconnects and replays an operation. The host owns admission,
retry policy, and disposal of any staged inputs.

### Optional statistics-guided Parquet staging

A trusted host may use `stagePinnedParquet` from `src/pinned-staging.js` inside
`prepare`. Enable this only for an executor that supports the hint contract and a
query whose plan has a known integer equality predicate. The operator decides whether
speculatively reading a whole file is appropriate. The default dispatcher does not
stage files and no deployed route enables this helper.

```js
// Within prepare(grant, signal), after verifying descriptor identity and logs.
const hints = await stagePinnedParquet({
  grant, objects: descriptor.objects, logs, column: "v", value: 42,
  bucket: env.DATA, signal,
  authorize: (file, stop) => mayReadEntireFile(grant, file, stop),
  maxFiles: 2, maxBytes: 128 * 1024,
});
return { ...envelope, hints };
```

The host must bind the verified descriptor and the staged log bodies to the
authenticated grant's tenant, reader, snapshot, policy epoch and canonical relative
R2 prefix ending in `/`. Each descriptor object carries `path`, `byte_size` and
lowercase `sha256`. Input logs and output hints carry `tenant`, `path` and a base64
`body`. The host provides the authoritative column and value from the bound query,
and `authorize` must return literal `true` for access to each entire candidate.
Never derive the grant, prefix, manifest, bucket or authority from caller JSON.

The supported case is one or two complete append-only Delta JSON commits from
version zero, at most 8 KiB combined and at most 512 descriptor objects. A candidate
needs matching safe integer min/max bounds, a content digest tag
(`arco.content.sha256`), a canonical simple relative Parquet path and an exact
descriptor entry. Missing or unsafe statistics, unsupported histories and exhausted
budgets leave the normal scan responsible for reads. Integrity, authorization,
ownership and storage failures abort the preparation. The helper validates every
selected file before issuing the first R2 request. The two transfers can overlap.
R2 GETs already issued may complete after cancellation.

Limits are two files, 64 KiB per file and 128 KiB total per request. Reduce
`maxBytes` to account for the remaining 256 KiB encoded envelope, base64 expansion
and serialization overhead. Account separately for transient copies and executor
memory. The executor must validate hint scope, manifest membership, size, digest,
full-object authorization and cache budget before reuse. Keep all files in the
scan manifest, even if statistics are wrong or a hint is absent. The normal read
path must handle misses. Continue checking every range and reauthorize before
disclosure. A hint can cost an unused GET. Measure those costs with target data
before enabling staging.
