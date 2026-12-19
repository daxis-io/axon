# Private managed COUNT refusal

This opt-in Workers-only probe uses the Axon `CountDispatch` named entrypoint from
`d6af20ccf0f7af1058114f98a8d1e1e8ad5e66c6` (#250 merge). It sends an unsigned request
and then a correctly signed synthetic V3 envelope with a fresh owner, execution,
profile and deadline. The signed request can look up exactly one admission key in
a scoped, stateless CONTROL service that always returns absence for that key.
The stand-ins expose only the declared RPC methods. Every declared CONTROL
operation except the scoped lookup throws, as do the declared COUNT_LEAF and
TABLES methods. The Workers have no bucket or compute bindings.

| Request | Expected response | Expected observed operations |
| --- | --- | --- |
| Unsigned via `CountDispatch` | 401 `unauthorized` | None |
| Signed via `CountDispatch`, reservation absent | 403 `count_admission_missing` | One CONTROL `get` for the scoped owner/execution key, zero COUNT_LEAF calls and TABLES reads |
| Signed via dispatch default entrypoint | 404 `not_found` | None |

## Local gate

Use the retained macOS ARM64 Node and Wrangler tools from the
[#250 qualification](../ballista-managed-count/README.md). The harness checks the
Node and Miniflare versions, tool manifests and workerd executable digest against
the existing pins. It loads the dispatch Worker and its helper from this checkout
after comparing their exact bytes to the pinned Git tree. Run from the Axon root
with `node22` and `tools_package` set to absolute paths.

```sh
fixture=dist-exec/qualification/private-count-refusal
sandbox=dist-exec/qualification/ballista-managed-count/localhost.sb
scratch=$(mktemp -d "${TMPDIR:-/private/tmp}/qualify-private-count-refusal.XXXXXXXX")
env -i PATH=/usr/bin:/bin /usr/bin/sandbox-exec -f "$sandbox" \
  "$node22" "$fixture/qualify.mjs" "$tools_package" "$scratch/observed.json"
env -i PATH=/usr/bin:/bin /usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*)' \
  "$node22" "$fixture/verify.mjs" "$scratch/observed.json" "$scratch/receipt.json"
```

The Node runner starts workerd on loopback. The caller Worker in that workerd
process forwards over a named Service binding to a local subclass of the pinned
`CountDispatch`. The subclass wraps the three bindings in the dispatch isolate
and runs the unchanged Axon handler. It forwards the exact scoped CONTROL GET
and records and blocks other member accesses before RPC. It sends a trace batch
for every named request, including an empty batch for the unsigned request. The
default entrypoint is the original export.

Outside workerd, the verifier reconciles the dispatch trace and stand-in events
with each response and writes a receipt tied to the observations by SHA-256.
Four controls reach and trigger the declared callee tripwires. An undeclared
`TABLES.unlistedProbe` call rejects over raw RPC without a callee log. The same
operation through the local wrapper rejects and leaves a dispatch event. Check
that the verifier also rejects that real event when it appears in a refusal
trace, using a fresh output path.

```sh
jq '.cases.missing_reservation.dispatch_traces[0] += .cases.tripwire_control.dispatch_traces[0]' \
  "$scratch/observed.json" > "$scratch/unlisted-in-refusal.json"
# Expect a nonzero exit and no receipt.
"$node22" "$fixture/verify.mjs" "$scratch/unlisted-in-refusal.json" "$scratch/rejected-receipt.json"
```

Both output paths must be new. No admission reservation is created.

## Reviewed disposable provider stage

Provider execution is pending. Main has the named `CountDispatch` service and a
Container-oriented egress overlay. The existing private M3 bridge targets the
door's control/query surface. A provider run needs an approved Workers-only
operator invoker that can address `CountDispatch` by named Service binding
inside the account, without a deployed HTTP route. The candidate below uses a
temporary authenticated Wrangler edge-preview proxy. Its provider behavior is
pending. There is no merged hosted durable lifecycle authority wired to this
dispatch path. This stage would qualify hosted refusal against the empty RPC
stand-in only. A durable-authority claim needs an independently reviewed binding to the
real isolated authority and evidence that the expected key is absent there.

1. Obtain the stage owner's approval for the exact account, per-run Worker names,
   time window, one transport preflight and one request per refusal case, spend
   bound, private operator access and STOP operator. Confirm the campaign owns its
   names and verify the account already has a `workers.dev` subdomain. Keep the
   invoker disabled until the stage is prepared. Both stage Workers use the pinned
   dispatch compatibility date, `workers_dev = false`, `preview_urls = false`,
   and no routes or custom domains. Provision zero Containers, buckets, R2
   bindings, data credentials and durable namespaces. Abort if the subdomain is
   absent or if private invocation, persisted tracing or stand-in logs are unavailable.
2. Review the two configurations and dry-run locally before provisioning. The
   stand-in Worker uses [stand-ins.mjs](stand-ins.mjs), with only the scoped
   `ADMISSION_KEY` variable and no `TRACE` binding. Persist explicit stand-in logs
   with `observability.logs.head_sampling_rate = 1` and set
   `observability.logs.invocation_logs = false`. On dispatch, persist traces
   with `observability.traces.enabled = true` and
   `observability.traces.head_sampling_rate = 1`. Disable fetch invocation logs
   on dispatch. For dispatch, copy
   [wrangler.private-count.toml](../../crates/front-door/worker/wrangler.private-count.toml)
   as a scratch overlay, keeping its entry module and helper resolution rooted at
   the pinned source. Replace every resource name with an approved disposable name
   and replace the R2 and leaf bindings with the named Service bindings below.
   Pick fresh 64-character lowercase hex owner, execution and profile values.
   Set `OUTPUT_URI_PREFIX = "r2://axon-count-refusal/<run>/"` as a logical scope,
   `COUNT_OWNER_SHA256` to the synthetic owner digest, and `ADMISSION_KEY` to
   `<run>/_ops/count-admission-v1/<owner>/<execution>`. Record source, bundle
   hashes and deployed Worker version IDs in the receipt. Deploy the stand-ins
   first, then the unchanged dispatch Worker modules, with
   the invoker still disabled. Use the [Workers Logs settings](https://developers.cloudflare.com/workers/observability/logs/workers-logs/#invocation-logs)
   and [tracing settings](https://developers.cloudflare.com/workers/observability/traces/#how-to-enable-tracing).

   | Worker | Binding | Destination |
   | --- | --- | --- |
   | Dispatch | `CONTROL` | Stage stand-ins, `EmptyControl` |
   | Dispatch | `COUNT_LEAF` | Stage stand-ins, `DeniedCountLeaf` |
   | Dispatch | `TABLES` | Stage stand-ins, `DeniedTables` |
   | Approved private invoker | `COUNT_DISPATCH` | Stage dispatch, `CountDispatch` |

3. For the private invoker candidate, use pinned Wrangler 4.169.1 with plain
   `wrangler dev --config <scratch-config> --ip 127.0.0.1 --inspector-ip 127.0.0.1`.
   Set the explicit account ID and a single Service binding with
   `binding = "COUNT_DISPATCH"`, the exact same-account stage script name as
   `service`, `entrypoint = "CountDispatch"`, and `remote = true`. Use this
   command without `--local`, `--remote`, or `--tunnel`. Only the authorized
   operator may access the loopback invoker and its inspector. Confirm the
   target version and disabled routes before starting the proxy. With the
   signing key still absent, send an operator-authenticated transport-only
   `GET /v3/count` through the binding. Require 404 and a matching persisted
   dispatch trace with `cloudflare.entrypoint = CountDispatch` and
   `cloudflare.script_version.id` equal to the recorded preflight deployment
   version. A 404 alone also matches the default entrypoint. Abort if the trace
   is missing or ambiguous. See [remote binding support](https://developers.cloudflare.com/workers/local-development/bindings-per-env/),
   [named RPC entrypoints](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/)
   and [trace attributes](https://developers.cloudflare.com/workers/observability/traces/spans-and-attributes/).
4. Install a fresh 32-byte random key encoded as lowercase hex as
   `COUNT_DISPATCH_HMAC_KEY` through the
   approved secret path. Share it only with the authorized operator for signing
   the synthetic envelope. Record the active version after secret installation
   and keep that version fixed for the two refusal requests. Before signing,
   verify operator, preview-proxy, provider logging and any export or tail
   retention behavior. Workers fetch invocation logs can retain request
   headers, and the COUNT signature header has no documented redaction.
   If the signed headers could be retained or persisted tracing is unavailable,
   stop before sending the signed request. See [Workers Logs fetch request data](https://developers.cloudflare.com/workers/observability/logs/workers-logs/#fetch-request-data).
   Audit the bindings and open the private invoker for the two requests. Send
   `POST http://axon-count-dispatch.invalid/v3/count` through `COUNT_DISPATCH.fetch`, without redirects or retries. The body
   contains `contract_version: 3`, `identity.execution_id` and a fresh
   `deadline_at_ms`. Send the first request without COUNT signature headers.
   For the second, sign the exact UTF-8 body bytes after the prefix
   `axon-count-dispatch-v1\n<owner>\n<profile>\n1\n` with HMAC-SHA256.
   Supply the lowercase hex signature as `x-axon-count-signature-v1`, the
   profile as `x-axon-count-profile-sha256` and `1` as
   `x-axon-count-read-bytes`. Invoker authorization applies independently to
   both requests. Keep the signing key, signature and credentials out of logs
   and receipts.
5. Capture the status and error, and reconcile each request with its persisted
   dispatch trace for the exact version and named entrypoint. Keep one request
   in flight at a time. The unsigned 401 must have no CONTROL RPC span or
   stand-in method events. The signed 403 must have one CONTROL `get` call
   reconciled with one explicit `axon-count-refusal` missing event for the
   exact key. Neither should show a COUNT_LEAF or TABLES call in the trace or
   stand-in logs. Abort on extra calls or events, gaps, ambiguous attribution,
   response mismatch, drift or spend cap. Record the observed span and log
   counts and a sanitized evidence digest. Stand-in logs cover declared methods
   that reached their handlers. Report the calls visible to supported tracing
   and the declared-method events. The hosted run does not carry the local
   dispatch observer. The missing-reservation path precedes the live STOP read.
6. **STOP**, on completion or any failure. Disable the authorized invoker and
   revoke the disposable signing key. Verify the invoker is closed, drain its
   single outstanding request if present, and stop the Wrangler dev session to
   close the loopback listeners and retire the temporary preview proxy. Verify
   the session is closed or have the authorized owner revoke it, then remove
   the scratch invoker binding and config. This is the stage's operational STOP.
   The empty fixture cannot create or use a storage-backed STOP record. Delete the exact disposable
   dispatch Worker, then its stand-ins, and remove the campaign's invoker
   resources and remaining temporary secret material. Record closure and
   teardown separately from the refusal receipt.

This procedure leaves provider resources untouched during local qualification.
