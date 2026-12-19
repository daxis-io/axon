# Private managed COUNT refusal

This opt-in Workers-only probe uses the Axon `CountDispatch` named entrypoint from
`d6af20ccf0f7af1058114f98a8d1e1e8ad5e66c6` (#250 merge). It sends an unsigned request
and then a correctly signed synthetic V3 envelope with a fresh owner, execution,
profile and deadline. The signed request can look up exactly one admission key in
a scoped, stateless CONTROL service that always returns absence for that key.
The stand-ins expose only the declared RPC methods. Every declared CONTROL
operation except the scoped lookup throws, as do the declared COUNT_LEAF and
TABLES methods. The Workers have no bucket or compute bindings.

| Request | Expected response | Expected evidence |
| --- | --- | --- |
| Unsigned via `CountDispatch` | 401 `unauthorized` | None |
| Signed via `CountDispatch`, reservation absent | 403 `count_admission_missing` | One CONTROL `get` for the scoped owner/execution key, zero COUNT_LEAF calls and TABLES reads |
| Signed via dispatch default entrypoint | 404 `not_found` | No callee events. Routing check only. |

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
and runs the unchanged Axon handler source with those wrapped bindings. It
records calls to the exact scoped CONTROL GET and forwards them. It records and
blocks other property or method member accesses before RPC. For each named
request, it sends one dispatch trace batch, including an empty batch for the
unsigned request. The original default export is unwrapped. Its routing check
records only the reply and callee events for that request.

Outside workerd, the verifier reconciles each named response with its dispatch
trace and stand-in events. It derives the dispatch attempt counts from the two
named requests and records the default routing check separately. The receipt is
tied to the observations by SHA-256.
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

Hosted preflight is blocked on **Workers Observability Read**. Separate
read-only checks established that Wrangler OAuth works on the approved account
and that the account already has a `workers.dev` subdomain. Both tested
identities, Wrangler OAuth and the Cloudflare Access profile, received 403 from
persisted telemetry views. A verified dashboard export path remains unavailable
in the current environment. Resolve persisted read access before starting an
invoker or deploying this stage.

The authenticated localhost invoker is a separate unfinished hosted gate. The
local caller in this probe is a test fixture. Main's private M3 bridge targets
the door's control/query surface. The stage would qualify hosted refusal against
the empty RPC stand-in. A durable-authority claim requires a reviewed binding to
the real isolated authority and evidence that the expected key is absent there.

1. Obtain the stage owner's approval for the exact account, per-run Worker names,
   time window, one transport preflight and one request per refusal case, spend
   bound, private operator access and STOP operator. Confirm the campaign owns its
   names and repeat the [readbacks below](#readback-and-evidence). Keep the
   invoker disabled until the stage is prepared. Both stage Workers use the pinned
   dispatch compatibility date, `workers_dev = false`, `preview_urls = false`,
   and no routes or custom domains. Provision zero Containers, buckets, R2
   bindings, data credentials and durable namespaces. Abort if the subdomain is
   absent or if private invocation, persisted tracing or stand-in logs are unavailable.
2. Review the two configurations and dry-run locally before provisioning. The
   stand-in Worker uses [stand-ins.mjs](stand-ins.mjs), with only the scoped
   `ADMISSION_KEY` variable and no `TRACE` binding. Persist explicit stand-in logs
   with `observability.logs.enabled = true`, `persist = true`, and
   `head_sampling_rate = 1` under `observability.logs`. Set
   `observability.logs.invocation_logs = false` on both Workers. Persist
   dispatch traces with `enabled = true`, `persist = true`, and
   `head_sampling_rate = 1` under `observability.traces`. For dispatch, copy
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
   operator may access the loopback invoker and its inspector. The separate
   invoker gate needs an ephemeral, fail-closed operator capability on both
   methods, a fixed destination `http://axon-count-dispatch.invalid/v3/count`
   through the named binding, and only GET and POST on `/v3/count`. Verify
   locally that failed auth and other targets never reach the binding, and
   that the session capability stays local. Review the code and scratch config
   before enabling remote binding. Confirm the target version and disabled routes
   before starting the proxy. With the
   signing key still absent, send an operator-authenticated transport-only
   `GET /v3/count` through the binding. Require 404 and a matching persisted
   dispatch trace with `cloudflare.entrypoint = CountDispatch` and
   `cloudflare.script_version.id` equal to the recorded preflight deployment
   version. A 404 alone also matches the default entrypoint. Abort if the trace
   is missing or ambiguous. See [remote binding support](https://developers.cloudflare.com/workers/local-development/bindings-per-env/),
   [named RPC entrypoints](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/)
   and [trace attributes](https://developers.cloudflare.com/workers/observability/traces/spans-and-attributes/).
4. Install a fresh 32-byte random key as 64 lowercase hex characters in
   `COUNT_DISPATCH_HMAC_KEY` through the approved secret path. Record the active
   version after installation and keep it fixed for both POSTs. For the
   unauthenticated POST, put a unique, non-secret, deliberately non-hex sentinel
   in `x-axon-count-signature-v1` and omit the other COUNT auth headers. It must
   return 401 `unauthorized` through the same named target and version as the
   planned signed POST. Before signing, read back disabled invocation logging
   and confirm no header-capturing tails, Logpush jobs, exports, local HTTP dumps
   or inspector captures apply to the invoker, preview proxy or stage. Inspect
   the full persisted trace and event records for the sentinel window and the
   operator and proxy diagnostics that would be retained. Require the matching
   dispatch trace, no fetch invocation log with request headers, and no sentinel
   value in retained output. Stop on leakage, unavailable diagnostics or any
   inability to verify the retention behavior. Workers Logs may persist fetch
   request headers, and this header has no documented redaction guarantee.
   [Workers Logs fetch request data](https://developers.cloudflare.com/workers/observability/logs/workers-logs/#fetch-request-data)

   For the signed POST, validate the key against `^[0-9a-f]{64}$` and decode each
   hex pair to one byte, for example `Buffer.from(keyHex, "hex")` after validation.
   Use those 32 raw bytes as the HMAC-SHA256 key. Sign the UTF-8 prefix
   `axon-count-dispatch-v1\n<owner>\n<profile>\n1\n` followed by the exact
   UTF-8 bytes sent as the body. The body contains `contract_version: 3`,
   `identity.execution_id` and a fresh `deadline_at_ms`. Send the lowercase
   hex MAC as `x-axon-count-signature-v1`, the profile as
   `x-axon-count-profile-sha256` and `1` as `x-axon-count-read-bytes`. Send
   both POSTs through `COUNT_DISPATCH.fetch` without redirects or retries.
   Operator authentication applies independently to both POSTs. Keep the
   key, MAC and operator credentials out of logs and receipts.
5. Capture the status and error, and reconcile each request with its persisted
   dispatch trace for the exact version and named entrypoint. Keep one request
   in flight at a time. The unauthenticated 401 must show no CONTROL RPC span
   or stand-in method events. The signed 403 must show one logical CONTROL
   `get` reconciled with one explicit `axon-count-refusal` missing event for the
   exact key. Reconcile paired RPC spans using `jsrpc.caller_span_id` when shown,
   and use `jsrpc.method` and `jsrpc.operation` to identify reported calls and
   property accesses. Require zero reported COUNT_LEAF and TABLES calls in
   both windows. Abort on extra calls or events, gaps, ambiguous attribution,
   response mismatch, drift or spend cap. Stand-in logs cover declared methods
   that reach their handlers. Supported runtime spans can report caller or
   callee activity. An undeclared member may reject before a handler logs
   anything, and an attempt without a supported emitted span is unobservable
   through this hosted procedure. Report observed events and spans only. The
   missing-reservation path precedes the live STOP read.
6. **STOP**, on completion or any failure. Disable the authorized invoker and
   revoke the disposable signing key. Verify the invoker is closed, drain its
   single outstanding request if present, and stop the Wrangler dev session to
   close the loopback listeners and retire the temporary preview proxy. Verify
   the session is closed or have the authorized owner revoke it, then remove
   the scratch invoker binding and config. This is the stage's operational STOP.
   The empty fixture cannot create or use a storage-backed STOP record. Delete
   the exact disposable dispatch Worker, then its stand-ins, and remove the
   campaign's invoker resources and remaining temporary secret material. Record closure and
   teardown separately from the refusal receipt.

### Readback and evidence

Use the approved read identity with Cloudflare API v4. Check successful,
complete responses before starting and after any version change, including
secret installation. Recheck before the two POSTs and record closure after
teardown. A denied or incomplete read leaves that gate pending.

| Check | Readback and requirement |
| --- | --- |
| Approved account subdomain | `GET /accounts/{account}/workers/subdomain`. Require the existing subdomain. [API](https://developers.cloudflare.com/api/workers/subdomains/methods/get/) |
| Active version and bindings | For each stage script, `GET /accounts/{account}/workers/scripts/{script}/deployments`. Require `result.deployments[0].versions` to contain the single recorded version at 100%. Resolve the Worker ID from `GET /accounts/{account}/workers/workers` and inspect `GET /accounts/{account}/workers/workers/{worker_id}/versions/{version_id}`. Check the pinned date, exact binding types and named service targets. [Deployments](https://developers.cloudflare.com/api/workers/deployments/methods/list/) · [Worker list](https://developers.cloudflare.com/api/workers/methods/list/) · [Version](https://developers.cloudflare.com/api/workers/versions/methods/get/) |
| Public and preview URLs | `GET /accounts/{account}/workers/scripts/{script}/subdomain`. Require `enabled = false` and `previews_enabled = false` for both scripts. The account subdomain and potential URL strings can exist with both flags off. [API](https://developers.cloudflare.com/api/workers/legacy/scripts/subdomain/methods/get/) |
| Routes and custom domains | Page `GET /zones?account.id={account}` over the approved account and check `GET /zones/{zone_id}/workers/routes` for each returned zone for any binding to either script. For each script check all pages of `GET /accounts/{account}/workers/domains?service={script}`. Require zero matching routes and domains, including disabled or preview-only domains. [Zones](https://developers.cloudflare.com/api/zones/methods/list/) · [Routes](https://developers.cloudflare.com/api/workers/routes/methods/list/) · [Domains](https://developers.cloudflare.com/api/workers/domains/methods/list/) |
| Log and trace configuration | `GET /accounts/{account}/workers/workers/{worker_id}`. Read back `observability.logs`, `observability.traces`, `logpush` and `tail_consumers`. Require the capture settings above and check account-level exports and proxy diagnostics separately. [API](https://developers.cloudflare.com/api/workers/methods/get/) |

The operator records UTC request windows, exact deployment versions and client
status/error pairs. Use the [telemetry query API](https://developers.cloudflare.com/api/observability/telemetry/methods/query/)
with an ad-hoc `queryId`, `dry: true`, millisecond `timeframe`, and
`view: "traces"` or `"events"` for the stage scripts. Read all matching pages.
Use the trace IDs to inspect the persisted full spans and join them to explicit
stand-in events by trace or request ID where available. A trace summary or a
live tail alone cannot establish the required evidence. An approved operator
can use Workers & Pages → Worker → Observability and the documented JSON export
to obtain full details if that path is verified first. Keep the provider gate
pending if either the trace attributes or event details cannot be retrieved.
[Dashboard exports](https://developers.cloudflare.com/changelog/post/2026-02-06-observability-ui-refresh/)

Use operator-restricted scratch files (`umask 077`) for readbacks and telemetry
inspection. Create a separate allowlisted JSON evidence file with source and
bundle hashes, versions, per-case windows, trace/span or event IDs, entrypoints,
status/error pairs, observed operation counts, admission-key match, and STOP and
teardown results. Omit raw headers, URLs with tokens, request bodies,
credentials and identifying account or operator details from the shareable
receipt. Hash the final sanitized bytes with
`shasum -a 256 sanitized-evidence.json > sanitized-evidence.sha256` and verify
with `shasum -a 256 -c sanitized-evidence.sha256`. Retain the JSON and digest in
the approved qualification evidence store. Retain any raw reads only under the
operator's restricted access and approved retention policy. Record the
retention location and evidence digest in the receipt.

This procedure leaves provider resources untouched during local qualification.
