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
- The private coordinator arms a durable cleanup alarm and flushes a `pending` record before starting. It commits its non-secret
  routing fingerprint after inactivity setup and the health probe. After Durable Object replacement, the
  running coordinator is re-probed and serves new work only with a matching committed record and the required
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
