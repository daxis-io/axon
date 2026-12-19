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
| Unsigned via `CountDispatch` | 401 `unauthorized` | Empty local dispatch trace and no callee events. |
| Signed via `CountDispatch`, reservation absent | 403 `count_admission_missing` | One CONTROL `get` for the scoped owner/execution key, zero COUNT_LEAF calls and TABLES reads |
| Signed via dispatch default entrypoint | 404 `not_found` | Local routing check with callee events only. No callee events expected. |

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
`CountDispatch`. The unchanged Axon handler runs with three wrapped bindings.
The observer's JavaScript `get` trap intercepts property reads, including method
lookups, at the binding caller inside the dispatch isolate. Other reflection
falls outside the trap. The wrapper records and forwards calls to the exact
scoped CONTROL GET and blocks other property reads before RPC. For each named
request it sends one dispatch trace batch, including an empty batch for the
unsigned request. The original default export is unwrapped. The local 404
routing check records only the reply and callee events. Undeclared operations
that reject before reaching a callee logger are unobserved in that case.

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

## Pending hosted acceptance

No hosted run has taken place. Wrangler OAuth works on the approved stage
account with its existing `workers.dev` subdomain. Both Wrangler OAuth and the
Cloudflare Access profile received 403 when reading persisted telemetry.
Workers Observability Read remains the blocker. A dry telemetry check can
establish query authorization only. Acceptance requires retrieving and
reconciling actual persisted traces and event records.

- Use the existing stage account authorization, $100 cap and recorded STOP
  owner. The disposable Workers stay route-disabled, with no public or preview
  URLs, custom domains, Containers, storage bindings or data credentials.
  Acceptance requires readback of the active deployment versions, named
  bindings and ingress settings, plus a record of STOP and teardown.
- The authenticated fixed-GET invoker is being developed separately. Transport
  acceptance requires a no-signing-key GET and a persisted trace that identifies
  the named `CountDispatch` entrypoint and the exact deployed version. The
  default entrypoint can also return 404.
- A malformed nonsecret sentinel is a separate header-retention preflight.
  The genuinely unsigned POST carries no COUNT signing headers and must return
  401 `unauthorized`. Keep the signing-key process free of inspector listeners
  and verify that the invoker, proxy and provider telemetry retain no signing
  headers before a signed POST. The signer uses the 32 raw bytes decoded from
  the 64-character lowercase hex key.
- The signed POST must return 403 `count_admission_missing` with one scoped
  CONTROL GET against the empty stand-in. The unsigned case must show zero
  reported CONTROL operations. Both cases must show zero reported COUNT_LEAF
  and TABLES operations. Reconcile the response with supported persisted RPC
  spans and the stand-in's declared-method logs per request. Undeclared attempts
  that emit neither are unobservable. This stage covers refusal against the
  empty stand-in. Hosted durable authority remains unverified.
- Retain the source and deployment pins, per-request status and operation counts,
  and the trace and event identifiers needed to reconcile them. Retain sanitized
  evidence with its SHA-256 digest in the qualification evidence store. Keep raw
  evidence under restricted operator access.
