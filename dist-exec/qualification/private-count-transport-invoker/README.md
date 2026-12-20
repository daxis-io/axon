# Private COUNT transport invoker

This opt-in loopback Worker is for the single transport check in [Axon #253](https://github.com/daxis-io/axon/pull/253).
An operator authenticates to `GET http://127.0.0.1:18787/v3/count` with a fresh
32-byte random capability encoded as lowercase hex in a Bearer header. The
Worker checks the capability before accessing the binding. It makes one
`COUNT_DISPATCH.fetch` call per accepted request, sending a new unsigned
`GET http://axon-count-dispatch.invalid/v3/count` with no query, headers or
body. Redirects are manual and the invoker makes no retries. Incoming methods,
paths, query parameters and bodies cannot change the bound request.

The invoker allows up to three seconds for the binding response and body. It
returns a fresh 404 JSON response only for the pinned handler's
`application/json` 404 with body `{"error":"not_found"}`. An unexpected response
or a binding failure returns 502, and a missed deadline returns 504. The deadline
bounds the local response. Confirm settlement in the persisted provider trace
before considering another session.

## Offline check

From the Axon root, use a Node 22+ executable and the existing locked Wrangler
4.169.1 install. By default the test resolves tools from
`dist-exec/crates/scan-leaf-worker/package.json`. To reuse an existing install
elsewhere, set `tools_package` to the absolute path of its package.json, next to
its installed node_modules.

```sh
fixture=dist-exec/qualification/private-count-transport-invoker
AXON_WRANGLER_PACKAGE="$tools_package" node --test "$fixture/invoker.test.mjs"
```

On macOS, the existing [loopback sandbox](../ballista-managed-count/localhost.sb)
can enforce the network boundary for the same test. Use absolute paths for
`node_bin` and `tools_package`.

```sh
env -i PATH=/usr/bin:/bin AXON_WRANGLER_PACKAGE="$tools_package" \
  /usr/bin/sandbox-exec -f dist-exec/qualification/ballista-managed-count/localhost.sb \
  "$node_bin" --test "$fixture/invoker.test.mjs"
```

The test parses a temporary copy of the template and checks Wrangler's
process-environment secret loading with an ephemeral value. It uses a real
named Service binding in local workerd with the Axon `CountDispatch` handler
and an in-memory audit fixture. The suite exercises client refusal, credential
stripping, fixed request shape, and response and deadline handling.

## Provider gate remains closed

[wrangler.transport.example.toml](wrangler.transport.example.toml) is an example
with unresolved account and script names. After separate review and successful
preflight, an approved operator can prepare a private scratch copy with the
approved account ID, exact disposable dispatch **script name** as `service`,
and an absolute `main` path to the reviewed `invoker.mjs`. The single Service
binding declares `entrypoint = "CountDispatch"` and `remote = true` on the
binding. Keep the listener and inspector at `127.0.0.1`, with
`workers_dev = false`, `preview_urls = false` and no routes or custom domains
for the stage targets. Review the scratch copy and target readbacks against
the [#253 hosted runbook](https://github.com/daxis-io/axon/blob/152a0aac1539c5b6fb900729bedc4db8cb7734c6/dist-exec/qualification/private-count-refusal/README.md#reviewed-disposable-provider-stage).
[Wrangler configuration](https://developers.cloudflare.com/workers/wrangler/configuration/) ·
[Service binding support](https://developers.cloudflare.com/workers/local-development/bindings-per-env/)

Before enabling the binding, verify Workers Observability Read access and
retrieval of full persisted traces, the exact active deployment and version
at 100% for each stage script, the route, domain and preview flags, and the
approved account's capability to start and retire Wrangler's authenticated
temporary preview proxy. Confirm the proxy and inspector diagnostics will
keep credentials out of retained output. The proxy session is distinct from
target preview URLs. Opening it requires explicit provider authorization. The
mode for that later session is plain pinned `wrangler dev` with the reviewed
scratch config. `--local` disables the remote binding and `--remote` executes
the invoker itself remotely.
[Remote bindings](https://developers.cloudflare.com/workers/local-development/#remote-bindings) ·
[Telemetry API](https://developers.cloudflare.com/api/observability/telemetry/methods/query/)

For that reviewed session, generate the capability inside a private operator
shell with command tracing disabled. Export it only to the local Wrangler and
client processes, then unset it at teardown. Pinned Wrangler loads it through
`secrets.required` from the process environment when the scratch directory
contains no `.dev.vars*` or `.env*` files. Keep the capability out of command
arguments, files, logs and inspector captures. Use a new capability for each
session. [Wrangler local secrets](https://developers.cloudflare.com/workers/wrangler/environments/#secrets-in-local-development)

```sh
export COUNT_TRANSPORT_CAPABILITY="$(node -p 'require("node:crypto").randomBytes(32).toString("hex")')"
```

Use the following client once after the approved loopback listener is ready.
It prints only the UTC request window, HTTP status and error. Stop the dev
session and retire the proxy after the check or on any failure.

```sh
node --input-type=module <<'NODE'
const capability = process.env.COUNT_TRANSPORT_CAPABILITY;
if (!capability || capability.length !== 64 || !/^[0-9a-f]{64}$/.test(capability)) {
  throw new Error("Missing fresh operator capability");
}
const start = new Date().toISOString();
const response = await fetch("http://127.0.0.1:18787/v3/count", {
  headers: { authorization: `Bearer ${capability}` },
  redirect: "manual",
  signal: AbortSignal.timeout(5000),
});
const { error } = await response.json();
const accepted = response.status === 404 && error === "not_found";
console.log({ start, end: new Date().toISOString(), status: response.status,
  error: accepted ? error : "transport_check_failed" });
if (!accepted) process.exitCode = 1;
NODE
unset COUNT_TRANSPORT_CAPABILITY
```

Require one unambiguous persisted Cloudflare trace in that request window for
the pinned script and deployment version, matching `GET /v3/count`,
`cloudflare.entrypoint = CountDispatch` and the preflight
`cloudflare.script_version.id`. The dispatch default export also returns the
same 404. Treat a missing or ambiguous trace, version drift or a response
mismatch as an unresolved provider verdict. Record only sanitized status, time,
version and trace identifiers. [Cloudflare trace attributes](https://developers.cloudflare.com/workers/observability/traces/spans-and-attributes/)
