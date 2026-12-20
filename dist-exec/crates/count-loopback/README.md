# Private COUNT loopback transport

Set the receiver's single `LEAF_ENDPOINTS` to an HTTP origin such as
`http://127.0.0.1:49152`. Set the forwarder's `COUNT_LOOPBACK_LISTEN` to the
same numeric address and explicit non-default port, and give it
`COUNT_STAGING_ENABLED=1`. The forwarder accepts only `POST /v3/count` with a
`Host` header equal to the listener's socket address, including the port. Use
`[::1]:49152` for IPv6. The numeric address and non-default port let the
existing client send the exact `Host` header. The native executor uses a
distinct loopback endpoint.

The owning private Durable Object calls `startCountContainer(ctx, env,
receiverEnv)` from `front-door/worker/src/count-egress.js`. Its own Worker
module must export `CountEgress` so `ctx.exports.CountEgress` resolves in that
module. Give that Worker's environment the `COUNT_DISPATCH` Service binding
to the named `CountDispatch` entrypoint and set `COUNT_STAGING_ENABLED=1` there
for the opted-in receiver. Use `compatibility_date = "2026-11-01"` to match
the template and the local Workerd tests. That date enables `ctx.exports`
by default. [Workers context exports](https://developers.cloudflare.com/workers/runtime-apis/context/#exports)

The bootstrap helper holds the owning Durable Object's concurrency gate
while it checks the stopped Container, registers the fixed HTTP intercept on
`axon-count-dispatch.invalid`, and starts the `base` image with Internet access
disabled. It rechecks the running state and startup prerequisites after
registration completes. The forwarder uses the fixed intercept origin with
proxies, redirects, and retries disabled. [Durable Object concurrency gate](https://developers.cloudflare.com/durable-objects/api/state/#blockconcurrencywhile)
[Cloudflare outbound interception](https://developers.cloudflare.com/containers/configuration/outbound-traffic/)

The [standalone binding template](../front-door/worker/wrangler.count-egress.toml)
shows the local egress module and named binding in isolation. It has no public
route, disables preview and workers.dev URLs, and defaults the staging flag to
`0`. The owning Durable Object's module and environment supply the live
intercept export and bindings described above.

Run the loopback listener in a dedicated trusted network namespace. It
validates the request format and forwards the signature, profile digest,
allowance, and original JSON bytes. It caps concurrent requests at eight and
holds up to 1,024 replay entries in process through their original deadlines.
The signing receiver and dispatch authority hold the HMAC key, and the leaf
shared secret stays at its existing endpoints. A peer in the Container
namespace can bypass the listener and reach the fixed intercept. That path
still reaches the same protected `CountDispatch`, which checks the HMAC,
admission receipt, and STOP, and the same leaf, which claims the read durably.
Both hops reject deadlines more than 30 seconds ahead. The receiver's COUNT
limit is 10 seconds.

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

The local tests use Node 22.17.0, Miniflare 5.20261127.1-beta and Workerd
1.20261127.1 with Worker compatibility date `2026-11-01`. The native smoke
uses the production router and HTTP client with a test-only DNS override
mapping the fixed origin to Miniflare's loopback socket. A local test Worker
invokes the named egress entrypoint. Workerd executes the egress, named
Service bindings, and Durable Object concurrency gate. The startup tests
substitute a double for the Container API.

Staging still needs a private Durable Object caller for the start helper,
receiver image and process wiring, and a qualified scoped adapter for the
TABLES fixture and the receiver's CONTROL and exchange paths. Real Container
DNS, TPROXY interception, and stop/drain behavior remain provider gates
before enabling staging.

## Isolated COUNT store startup probe

The optional `count-store-binding` library serves a dedicated numeric loopback socket.
It accepts one in-flight request and sends one outbound request for each valid probe.
The request is exactly `POST /v1/count-store` with the bytes `{"op":"binding"}`.
The listener has a three-second deadline covering body receipt and the complete reply.
It accepts a successful, valid same-role binding reply of at most 4 KiB. The transport
uses neither a proxy, redirects, nor retries.

The trusted owner fixes the role before starting the listener. Each role needs its own
Container interception registration and its own named Service binding.

| Role | Fixed HTTP interception host | Handler | Named Service binding |
| --- | --- | --- | --- |
| Coordinator | `axon-count-store-coordinator.invalid` | `CountCoordinatorStoreEgress` | `COUNT_COORDINATOR_STORE` → `CountCoordinatorStore` |
| Executor | `axon-count-store-executor.invalid` | `CountExecutorStoreEgress` | `COUNT_EXECUTOR_STORE` → `CountExecutorStore` |

Each handler accepts only its own exact URL and probe and holds one slot per
role per Worker isolate from before body reading. If a probe is still pending
after two seconds, its caller receives 408. The deadline aborts body reading
and prevents dispatch if body validation is still pending. An admitted
zero-argument `binding()` RPC retains the slot through fulfillment or rejection.
`ctx.waitUntil()` extends the invocation after the response within the Workers
execution limit. If the invocation ends without observing settlement, the slot
stays busy in the isolate and later probes receive 503. The root and execution
in a successful reply come from the prebound Service. The client can compare
that reply with its expected scope using `CountStoreClient::new_expecting`.

These pieces are unwired. An executor in the coordinator Container's network
namespace could call the coordinator interception host directly. The different
hostnames do not isolate those processes. Production needs a trusted startup
path that registers only the appropriate intercept per role in isolated
Container namespaces and prebinds that role's Service to its deployment scope.
There is no production caller or Worker export for this route.

From the repository root, with the scan-leaf-worker lockfile's Node dependencies:

```sh
cargo shared test --manifest-path dist-exec/Cargo.toml --locked -p axon-count-loopback \
  --features count-store-binding --lib --bin axon-count-loopback -j2 \
  --message-format=json-render-diagnostics
AXON_COUNT_BINDING_TEST_BIN=/absolute/path/from/cargo/axon_count_loopback-LIB_TEST_HASH \
AXON_COUNT_LOOPBACK_TEST_BIN=/absolute/path/from/cargo/axon_count_loopback-BIN_TEST_HASH \
  node --test dist-exec/crates/front-door/worker/test/count-store-egress.test.mjs \
  dist-exec/crates/front-door/worker/test/count-egress.test.mjs
```

The binding test substitutes a test-only DNS override and loopback host dispatcher
for Container DNS and interception. Real Workerd (1.20261127.1) via Miniflare
(5.20261127.1-beta) runs the two named egress handlers and named Service RPCs. A
test-only Store supplies the reviewed #247 `binding()` contract and fixture pins
without the store adapter or buckets. The Rust test uses the merged wire decoder
and `new_expecting` for matching and mismatched role, root, and execution. The
test exercises local transport and does not qualify hosted interception or
Container namespace isolation.

## Role registration and start (preparatory, unwired)

`front-door/worker/src/count-role-bootstrap.js` is a default-off helper that no
entry, route, binding or wrangler file references. `startCountRoleContainer(ctx,
env, role, receiverEnv)` runs one transaction under the owning Durable Object's
start gate. The coordinator registers the signed COUNT dispatch intercept and
then its fixed binding intercept; the executor registers only its own. It then
starts the Container once with Internet disabled.

The handle, role, `ctx.id.name`, both authority pins, provider callbacks, egress
handlers, role bindings and receiver inputs are snapshotted, and re-verified for
identity after every registration and before start. Any rejection (including a
falsy one) or a swap starts nothing further. A false or rejected start is an
unconfirmed, possibly partially applied outcome: it is refused and the handle
is never retried. Success also requires this claim's own completed state, so a
guard that returns true without running the callback is refused. A handle is single use: after the first
provider call it is never registered or started again, so a retry needs a fresh
handle. A start gate that rejects or never runs before any provider call does
not consume the handle. The record is per isolate; a handle shared across isolates is not
detected. A running Container is never adopted.

The bootstrap itself has no readiness wrapper. The opt-in receiver startup below
is the readiness consumer, and it never retires a launch it did not verify it
started. The generic `readiness.js` idle step (stop a Container it does not
own) does not meet that, so it is not used. The helper never destroys a
Container; an external start during registration is refused and left alone.

The optional fifth argument, `{ entrypoint: [argv...] }`, pins an exact start command. It is validated and copied once, and it is absent by default, which keeps
the image's own command. The start options carry `entrypoint` only when it is given.

## Opt-in receiver startup (unwired)

`front-door/worker/src/count-receiver-startup.js` starts ONE coordinator receiver
Container with the real receiver command, `axon-orders-revenue --authorized-handoff
<profile> <sha256>`. The command is pinned as `entrypoint`, and the profile path is
`/run/axon-count-receiver/profile.json`. Each step refuses before the next one runs:

1. Pins and inputs, checked before any provider call. `COUNT_RECEIVER_STARTUP_ENABLED` must be
   `1`. `COUNT_RECEIVER_IMAGE` must be a fully qualified, digest-pinned reference (OCI component
   grammar), and it must equal the handle's image. If `COUNT_RECEIVER_PROFILE_SHA256` is configured,
   it must equal the launch digest. The launch has a closed shape: a v4 launch id, a lowercase
   profile digest, a readiness bearer digest, a port in 1 to 65535, and string-only receiver env,
   copied once. The readiness bearer must not appear in env, and no proxy variable may be set.
2. The launch id is burned before the first provider operation and is never released. A retry with
   a fresh handle is refused, even after an ambiguous start, a lost registration or a failed
   inspection. Burned ids are bounded per owner (`MAX_BURNED_LAUNCHES`), and at capacity the
   launcher fails closed. Nothing here retries, stops or destroys a process.
3. `startCountRoleContainer` registers the dispatch intercept, then the coordinator store intercept,
   and then starts once with Internet disabled and a fresh launch label. Its optional `admit`
   callback is asked before each provider operation, so a lost owner or an expired attempt runs
   no later one. The image is pinned with `expectedImage`. The bootstrap reads `images.base` once,
   and the start uses that one value, so a getter that changes later refuses and never starts the
   later image.
4. `inspectCountRoleLaunch` confirms that the provider reports this claim's image and label on the
   captured handle.
5. The readiness verifier probes the receiver's endpoint, and the boot id is pinned. Inspection runs
   again, and only then is the launch published. Until that point, probes are refused.

Ownership is live. `liveHandle` is the owner's reader of the handle it holds now, and it is read at
every check. A caller's ctx is not proof of ownership. Every provider dispatch and every readiness
dispatch is checked against it, and a swap at any await refuses the attempt. A readiness reply that
arrives after a swap is never published.

One attempt runs at a time. A start or probe is refused while an attempt is in flight, or while a
readiness call is unsettled, and a refused call changes no state. Each start and probe has one
monotonic budget (`ATTEMPT_BUDGET_MS`, `PROBE_BUDGET_MS`), set before its first provider call. The
caller gets its refusal at the cutoff, even while a provider promise is held. The work keeps its fence
(no second activation) until it settles. After the cutoff, the work runs no later provider or readiness
operation, and a late result is refused. This is a refusal to the caller, not a claim that a held
provider call was cancelled. A refused readiness reply leaves the launch for a later probe. A
same-launch replacement is refused before any probe. Recovery needs a new launch id.

**Profile bytes.** This worker never sees the profile file. The caller passes `profileSha256` as
trusted owner input, and the start command carries it. The real receiver checks the bytes against
that digest on load (`Profile::load`). The native test stand-in checks them as well. Staging the
file is the separate supervisor PR's job. This module delivers nothing.

The test `front-door/worker/test/count-receiver-startup.test.mjs` runs in two tiers. The stub tier
always runs. It simulates the Container API and records the start command, and it covers ordering,
refusals, option validation, busy refusal, budget expiry, burned ids and capacity. The native tier
needs `AXON_ORDERS_REVENUE_TEST_BIN`. It launches the exact binary with the start argv and env, and
it is refused, not skipped, under GitHub Actions. It also covers the pinned boot, a wrong launch id
(expected to draw the receiver's 403), a same-launch replacement, a same-port replacement, handle
and provider drift, an announcement failure with reaping, and expiry during readiness.

Provider seams that the source does not supply, so this path is not deployable yet:

- Delivering the mode-0600 profile file to `/run/axon-count-receiver/profile.json` inside a
  mode-0700 directory owned by the receiver's user. The start options carry only the path.
- The production control and exchange storage for the receiver. The receiver env is caller-supplied.
- Running the loopback forwarder next to the receiver. A Container has one start command here.

Residual limits: burned ids and the published launch live in one isolate's memory, so a Durable
Object restart forgets them. This is a deployment seam. The inspection helper returns refused at its
own 2 s deadline, while its provider call may still be pending. The launcher keeps the global fence
up until that provider call settles (`inspectCountRoleLaunch(..., { track })`). A fresh handle or
launch is refused in the meantime, and no second inspection starts. The helper's default timeout and
its single-call limit are unchanged. The Container API, DNS, interception and network namespaces are simulated in
the tests, and no provider call is made.

```sh
AXON_COUNT_RUNTIME_PACKAGE=/path/to/scan-leaf-worker/package.json \
AXON_ORDERS_REVENUE_TEST_BIN=/absolute/path/from/cargo/axon-orders-revenue \
  node --test dist-exec/crates/front-door/worker/test/count-receiver-startup.test.mjs
```

## Optional pairing with the real scoped Store Worker

`count-store-pair.test.mjs` pairs the same relay with the actual `CountCoordinatorStore`
and `CountExecutorStore` entrypoints of the reviewed scoped Store Worker, with no stub
Store. It skips on ordinary checkouts. Select it with `AXON_COUNT_STORE_PAIR=1`; then it
fails, rather than skips, on a missing input, a source whose `src/count-store-entry.js`,
`count-store.js` or `lib.js` differs from the pinned verified hashes, or a missing named
binding. Point `AXON_COUNT_STORE_PAIR_SOURCE` at the `crates/front-door/worker` directory of
a checkout or `git archive` of that Store, and `AXON_COUNT_BINDING_TEST_BIN` at the lib test
executable built above.

```sh
AXON_COUNT_STORE_PAIR=1 AXON_COUNT_STORE_PAIR_SOURCE=/path/to/store/crates/front-door/worker \
AXON_COUNT_BINDING_TEST_BIN=/absolute/path/from/cargo/axon_count_loopback-LIB_TEST_HASH \
  node --test dist-exec/crates/front-door/worker/test/count-store-pair.test.mjs
```

The Store's `CONTROL` and `OUTPUT` bindings are counting doubles, so the test can assert
zero bucket operations on the binding-only path, refused writes and selectors (and one
positive control read that does count). Container DNS and interception remain simulated,
and every Worker here is a separate namespace: the shared-namespace caveat above is not
exercised.
