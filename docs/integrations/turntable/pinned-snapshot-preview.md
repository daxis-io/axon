# Turntable pinned snapshot preview

Turntable owns authorization for its preview session. It checks identity, the app grant,
and Arco SELECT before issuing or renewing a grant. It also scopes proxy requests to
the authorized table, snapshot, objects, and byte ranges, and denies requests after
withdrawal. Axon runs the query in the browser through the existing
`deltalake-core` facade.

## Preview host and Axon entry point

Set `VITE_AXON_TURNTABLE_PREVIEW_ORIGIN` for the preview build to its exact canonical
HTTPS origin, including a non-default port when applicable. Supply the origin without
credentials, an explicit default port, a path, a trailing slash, a query, or a fragment.
Vite embeds this setting in the page and worker bundle at build time and includes the
existing checksum-pinned facade assets. Setting or changing the origin for a packaged
preview requires a fresh Vite build with the intended origin. Invoke the existing
Axon source entry point `apps/axon-web/src/services/facade-client.ts` from that origin
with a user-approved, fully qualified table name and explicit snapshot version.

```ts
const read = await authorizeFacade(
  {
    mode: 'turntable_preview',
    fullName: 'preview.analytics.snappy',
    version: 0,
    requestId: crypto.randomUUID(),
  },
  signal,
  Date.now() + 15_000,
);
const result = await read.query(
  {
    sql: 'SELECT category, SUM(value) AS total FROM fixture GROUP BY category ORDER BY category',
    maxBytes: 65_536,
  },
  signal,
);
```

The facade registers the selected snapshot as `fixture`. The host can check
`read.identity` against its selected table before running the query and call
`read.close()` if it abandons the read. A query closes its worker on completion
or failure. The worker independently checks the opted-in mode and origin before
requesting a plan. This entry point is for an opted-in preview host using Axon
source. The existing editor connection flow uses its legacy authorization path.

## Same-origin proxy contract

Use the existing Axon routes on the preview origin. All calls use the same-origin
session cookie, reject redirects, and request no caching. The same
`x-daxis-request-id` header correlates plan, renewal, and object requests for
one execution.

| Request | Contract |
| --- | --- |
| `POST /v1/catalog/read-access-plan` | Body `{ fullName, snapshotVersion }`. Echo the exact version in `x-axon-snapshot-version`. |
| `POST /object-grants/{grantId}/list` | Body `{ prefix: "_delta_log/" }`. Return `{ objects: [...] }` scoped to the grant. |
| `POST /object-grants/{grantId}/head` | Body `{ path }`. Return metadata for that granted object. |
| `GET /object-grants/{grantId}/range?path=…&start=…&end=…` | `end` is exclusive. Return HTTP 206, `application/octet-stream`, the exact `Content-Range`, and the strong ETag from list or head. |

The plan uses `plan_type: "brokered_delta"`, `deltaAccessMode: "delta_log"`,
and `policyAuthority: { "authority": "turntable", "directExternalEngineRead": "not_confirmed" }`.
It requires `list`, `head`, `get`, `rangeGet`, and `proxyRange` with
`batchSign: false`. Return an expiring, opaque, route-safe grant ID containing
only ASCII letters, digits, underscores, or hyphens. The logical `tableRoot` is
used to compare table identity. The reader currently accepts
`s3://<authority>/<path>`, `gs://<authority>/<path>`, `r2://<authority>/<path>`,
and `abfss://<authority>/<path>`. The authority accepts ASCII letters, digits,
underscore, dot, and hyphen. The required path also accepts slash and percent.
The proxy keeps storage credentials server-side and serves the bytes through the
range route.

For an expired grant, an object route can return an error body with
`"code": "grant_expired"`. The worker can request one renewal through the same plan
route using the same request ID, table, and version. A renewed grant must match the
original table ID and root. For an issued grant whose access has been withdrawn,
return HTTP 403 with `{"code":"blocked"}`. The worker fails the read immediately
without requesting renewal. A denied read, denied renewal, or invalid ETag or range
yields no Arrow IPC.

## Loopback fixture

From `apps/axon-web`, with its dependencies and Playwright Chromium installed, run
`node --experimental-strip-types --test tests/private-delta/turntable-preview.test.mjs`.
The fixture serves the checked-in Snappy Delta table at version 0 through the
loopback proxy. It calls the entry point above and checks the decoded aggregate,
the exact plan and object requests, changed ETag rejection, expiry with a denied
renewal, direct withdrawal with zero IPC and no renewal, and origin rejection in the
worker. It uses the checked-in facade assets and a synthetic session.

The GitHub CI **Browser external-memory artifact** job runs this fixture and
`tests/private-delta/package-contract.test.mjs` on the existing
`private_reader_candidate` opt-in dispatch, after installing Chromium and before
uploading the candidate. Ordinary pull requests also exercise the packaged
editor with its normal font links at `https://127.0.0.1:4189`.

## CI candidate for protected staging

To package a Turntable trial candidate, dispatch **CI** at the intended Axon ref with
`private_reader_candidate=true` and `turntable_preview_origin` set to the exact
intended origin. An empty origin retains the existing
`axon-web-private-reader-staging-candidate` artifact. With an origin, CI uploads
`axon-web-turntable-staging-candidate` only after checking the packaged files.
CI validates the supplied origin's HTTPS syntax and records it as the intended
build target. Hosted approval is a separate decision. The staging operator must
independently confirm the approved protected origin and compare it to
`turntable_origin` in `candidate.json` before
deploying the artifact or using a signed-in session. No real trial hostname has
been approved yet.

For a benchmark candidate, also set `turntable_benchmark_system_fonts=true`.
For local packaging, set `AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS=1` on the
`build-candidate` invocation. Packaging requires a Turntable origin and strips
the Google Fonts stylesheet and its two preconnect links from staged HTML before
hashing the files. The CSS uses its existing font stacks and falls back to the
browser's installed fonts. The receipt records `editor_font_policy: system-fallback`.
Default builds and ordinary staging candidates keep their Google Fonts links.
For a benchmark dispatch targeting `https://127.0.0.1:18443`, CI runs the editor
fixture against the actual candidate before upload and requires zero off-origin
attempts from the first navigation.

Use the successful run's commit and artifact archive digest to identify the
download. Inside the archive, `candidate.json` names the origin, app version,
commit, app entry, private worker, and engine WASM paths. Packaging checks the
Vite module entry referenced by `index.html` and the worker referenced by that
entry for the exact configured origin. The runtime manifest names the clean
source commit.

`engine-wasm-stack-attestation.json` binds the engine WASM and `engine.wasm.br`
to the source and lockfiles. The staged private facade is verified against the
existing package pins for the glue, Brotli body, and decoded WASM. The observed
hashes are recorded under `private_facade` in `candidate.json`.
`bundle-manifest.json` records SHA-256 for every path under `static/`, including
the private facade files. The receipt records the SHA-256 of both the engine
attestation and the file inventory.

Serve the files from `static/` at the approved protected origin. Before the
signed-in trial, compare served file bytes against the inventory and verify
that the facade WASM response has `Content-Type: application/wasm` and
`Content-Encoding: br`. For a client that decodes Brotli, compare the facade
WASM response against `private_facade.wasm_decoded_sha256` in `candidate.json`. The
host also needs the same-origin session and proxy routes described above and
a caller that selects `turntable_preview`.
