# Private COUNT loopback transport

The COUNT receiver can point its single `LEAF_ENDPOINTS` origin at the numeric
loopback socket where `axon-count-loopback` is listening. The forwarder requires
`COUNT_STAGING_ENABLED=1` and an explicit `COUNT_LOOPBACK_LISTEN` such as
`127.0.0.1:49152`. It accepts only `POST /v3/count` for that listener. The native
executor needs its own distinct loopback endpoint.

The Container must start with Internet access disabled. Its private Durable
Object calls `startCountContainer(ctx, env, receiverEnv)` from
`front-door/worker/src/count-egress.js`. The helper registers the exported
`CountEgress` entrypoint for HTTP on `axon-count-dispatch.invalid` before
starting the `base` image from the Durable Object's image map. Registration
requires a stopped Container, the staging flag, and the Service binding.
The forwarder sends one HTTP request to that origin, with proxies and redirects
disabled. See [Cloudflare outbound interception](https://developers.cloudflare.com/containers/configuration/outbound-traffic/)
and the [Durable Object Container API](https://developers.cloudflare.com/containers/api/durable-object-container/).

The separate [private Worker template](../front-door/worker/wrangler.count-egress.toml)
maps `COUNT_DISPATCH` to the named `CountDispatch` entrypoint. It disables
preview and workers.dev URLs and starts with `COUNT_STAGING_ENABLED=0`.
Use the private dispatch service name for the selected environment. Enable
`COUNT_STAGING_ENABLED=1` on the egress Worker for the opted-in receiver.
Keep the HMAC key at the signing receiver and
the dispatch authority, and the leaf shared secret at its existing endpoints.
The bridge passes the signature, profile digest, allowance, and original JSON
bytes. The bound dispatch owns signature and receipt validation and STOP.
The leaf's durable claim protects execution across receiver restarts. The
forwarder suppresses identical signed requests within its process through
their original deadline, including when a response is lost. Both hops reject
deadlines more than 30 seconds ahead. The receiver's COUNT limit is 10 seconds.

## Local checks

Run from the repository root with Node 22 and the scan-leaf-worker lockfile's
installed Wrangler dependencies. `AXON_COUNT_RUNTIME_PACKAGE` can point to an
isolated installation of the same lockfile.

```sh
cargo shared test --manifest-path dist-exec/Cargo.toml --locked -p axon-count-loopback --bin axon-count-loopback
cargo shared test --manifest-path dist-exec/Cargo.toml --locked -p axon-count-loopback \
  --bin axon-count-loopback --no-run
AXON_COUNT_LOOPBACK_TEST_BIN=/absolute/path/from/cargo/axon_count_loopback-TEST_HASH \
  node --test dist-exec/crates/front-door/worker/test/count-egress.test.mjs
```

The native smoke uses the production router and HTTP client with one test-only
DNS override mapping the fixed origin to Miniflare's loopback socket. A local
test Worker invokes the named egress entrypoint in place of Cloudflare
Container DNS and TPROXY. Workerd executes the egress and named Service
bindings. Container startup registration is checked against test doubles.

Staging still needs a private Durable Object caller for the start helper,
receiver image and process wiring, and a qualified scoped adapter for the
TABLES fixture and the receiver's CONTROL and exchange paths. Qualify those
paths and real Container interception together before enabling staging.
