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
  Allowed: GET/POST, `/healthz`, `/scan`, `/v1/metrics`, `/v3/<name>`. Nothing is injected: the
  caller's `x-leaf-shared-secret` is checked by the scan Worker / `/native` route as before.
  Containers still have `enableInternet: true` for R2 (S3 API); only these two hostnames are intercepted.
- Fail closed (503, no container start): hosted authorization missing, `PRIVATE_M3 != "1"`, no `LEAF`
  binding, no intercept API or entrypoint.
- Operator: `tools/private-bridge` (`wrangler dev --ip 127.0.0.1` with a `remote = true` service
  binding to the private door). It accepts loopback hosts only, forwards only `/healthz` and
  `/v1/{metrics,estimates,queries[/id[/cancel]]}`, adds no credential.

## Gates

Local (this PR): `node --test` in `front-door/worker` (mocks plus pinned workerd via Miniflare for the
service-binding path), `wrangler deploy --dry-run` of the door config with filled placeholders, Rust
config lint (`cargo test -p axon-front-door --test hosted_config`, run in CI).

Provider (NOT proven here; needed before any launch): (1) `interceptOutboundHttp` on plain-HTTP port 80 for a
made-up hostname works with `enableInternet: true` and the Rust coordinator's HTTP client resolves it;
(2) circular service-binding deploy order (`LEAF` <-> `STOP_STATUS`) is accepted; (3) request bodies
and headers survive the intercept for `/v3/tasks`; (4) `wrangler dev` remote service binding to a
Worker with no public ingress; (5) private STOP, caps and teardown end to end.
