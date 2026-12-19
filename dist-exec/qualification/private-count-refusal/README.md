# Private managed COUNT refusal

This opt-in Workers-only probe uses the Axon `CountDispatch` named entrypoint from
`d6af20ccf0f7af1058114f98a8d1e1e8ad5e66c6` (#250 merge). It sends an unsigned request
and then a correctly signed synthetic V3 envelope with a fresh owner, execution,
profile and deadline. The signed request can look up exactly one admission key in
a scoped, stateless CONTROL service that always returns absence for that key.
The service denies every other CONTROL operation. COUNT_LEAF and TABLES resolve
to throwing tripwires with no bucket or compute bindings.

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

The loopback caller forwards to the named binding in real workerd. An external
observer records the exact per-request binding activity, then four positive
controls verify that a wrong-scope lookup, CONTROL write, leaf call and TABLES
read are recorded and throw. The independent verifier asserts exact replies and
events and writes a sanitized receipt tied to the raw observations by SHA-256.
Both output paths must be new. No admission reservation is created.

## Reviewed disposable provider stage

Provider execution is pending. Main has the named `CountDispatch` service and a
Container-oriented egress overlay. The existing private M3 bridge targets the
door's control/query surface. A provider run needs an approved Workers-only
operator invoker that can address `CountDispatch` by named Service binding
inside the account, without a deployed HTTP route. An authorized loopback-only
local invoker with a remote named binding is a candidate once its support for
the route-disabled service is demonstrated. Confirm that path before activation.
There is no merged hosted durable lifecycle authority wired to this dispatch
path. This stage would qualify hosted refusal against the empty RPC stand-in
only. A durable-authority claim needs an independently reviewed binding to the
real isolated authority and evidence that the expected key is absent there.

1. Obtain the stage owner's approval for the exact account, per-run Worker names,
   time window, single request per case, spend bound, private operator access and
   STOP operator. Preflight the named invoker path and confirm the campaign owns
   its names. Keep the invoker disabled. Both stage Workers use the pinned
   dispatch compatibility date, `workers_dev = false`, `preview_urls = false`,
   and no routes or custom domains. Provision zero Containers, buckets, R2
   bindings, data credentials and durable namespaces. Abort if deployment
   requires any of them or if private invocation or unsampled audit is unavailable.
2. Review the two configurations and dry-run locally before provisioning. The
   stand-in Worker uses [stand-ins.mjs](stand-ins.mjs), with only the scoped
   `ADMISSION_KEY` variable and no `TRACE` binding. Enable stand-in observability
   with `head_sampling_rate = 1` for the stage window. For dispatch, copy
   [wrangler.private-count.toml](../../crates/front-door/worker/wrangler.private-count.toml)
   as a scratch overlay, keeping its entry module and helper resolution rooted at
   the pinned source. Replace every resource name with an approved disposable name
   and replace the R2 and leaf bindings with the named Service bindings below.
   Record source, bundle hashes and deployed Worker version IDs in the receipt.
   Deploy the stand-ins first, then dispatch, with the invoker still disabled.

   | Worker | Binding | Destination |
   | --- | --- | --- |
   | Dispatch | `CONTROL` | Stage stand-ins, `EmptyControl` |
   | Dispatch | `COUNT_LEAF` | Stage stand-ins, `DeniedCountLeaf` |
   | Dispatch | `TABLES` | Stage stand-ins, `DeniedTables` |
   | Approved private invoker | `COUNT_DISPATCH` | Stage dispatch, `CountDispatch` |

3. Set a disposable canonical `OUTPUT_URI_PREFIX` of the form
   `r2://axon-count-refusal/<run>/` as a logical scope only. Set
   `COUNT_OWNER_SHA256` to the synthetic owner digest, and `ADMISSION_KEY` to
   `<run>/_ops/count-admission-v1/<owner>/<execution>`. Pick fresh 64-character
   lowercase hex owner, execution and profile values. Install a fresh 32-byte
   random key encoded as lowercase hex as `COUNT_DISPATCH_HMAC_KEY` through the
   approved secret path. Share it only with the authorized operator for signing
   the synthetic envelope. Audit the bindings and open the private invoker for
   the two requests. Send `POST http://axon-count-dispatch.invalid/v3/count`
   through `COUNT_DISPATCH.fetch`, without redirects or retries. The body
   contains `contract_version: 3`, `identity.execution_id` and a fresh
   `deadline_at_ms`. Send the first request without COUNT signature headers.
   For the second, sign the exact UTF-8 body bytes after the prefix
   `axon-count-dispatch-v1\n<owner>\n<profile>\n1\n` with HMAC-SHA256.
   Supply the lowercase hex signature as `x-axon-count-signature-v1`, the
   profile as `x-axon-count-profile-sha256` and `1` as
   `x-axon-count-read-bytes`. Invoker authorization applies independently to
   both requests. Keep the signing key, signature and credentials out of logs
   and receipts.
4. Capture exact status/error tuples and the stand-ins' complete
   `axon-count-refusal` audit events in separate request windows with one
   request in flight. Independently check the two named cases against the table
   above and record the expected key match, per-binding counts and a digest of
   the sanitized evidence. The signed missing lookup must be visible. Abort on
   any other event, missing audit evidence, response mismatch, resource drift
   or spend cap. The missing-reservation path precedes the live STOP read.
5. **STOP**, on completion or any failure. Disable the authorized invoker and
   revoke the disposable signing key. Verify the invoker is closed, drain its
   single outstanding request if present, and detach its `COUNT_DISPATCH`
   binding. This is the stage's operational STOP. The empty fixture cannot
   create or use a storage-backed STOP record. Delete the exact disposable
   dispatch Worker, then its stand-ins, and remove the campaign's invoker
   resources and remaining temporary secret material. Record closure and
   teardown separately from the refusal receipt.

This procedure leaves provider resources untouched during local qualification.
