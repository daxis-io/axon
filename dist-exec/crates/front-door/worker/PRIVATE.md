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

## Gates

Local (this PR): `node --test` in `front-door/worker` (mocks plus pinned workerd via Miniflare for the
service-binding path), `wrangler deploy --dry-run` of the door and bridge configs, Rust config lint
(`cargo test -p axon-front-door --test hosted_config`, in CI).

Registration is a direct Durable Object `ctx.container.interceptOutboundHttp` with named `WorkerEntrypoint`
exports from `ctx.exports`. Axon uses no Container SDK, so no `ContainerProxy` export applies (source and docs
trace 1ceedecb confirms).

Provider (NOT proven; needed before any launch): (1) real plain-HTTP interception of the synthetic hosts on port 80
with `enableInternet: true`, resolved by the Rust coordinator's HTTP client; (2) Plan A for the circular bindings;
(3) request bodies and headers survive the intercept for `/v3/tasks`; (4) startup and restart: `container.running`
flips at `start()` (the cold-start memo bounds overlap only on that assumption) and intercepts re-register on every
start; (5) `wrangler dev` remote service binding to a Worker with no public ingress; (6) private STOP, caps, binding
and teardown end to end.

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
