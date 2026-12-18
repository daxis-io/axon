# Turntable pinned snapshot preview

Turntable owns authorization for its preview session. It checks identity, the app grant,
and Arco SELECT before issuing or renewing a grant. It also scopes proxy requests to
the authorized table, snapshot, objects, and byte ranges, and denies requests after
withdrawal. Axon runs the query in the browser through the existing
`deltalake-core` facade.

## Preview host and Axon entry point

Set `VITE_AXON_TURNTABLE_PREVIEW_ORIGIN` for the preview build to its exact canonical
HTTPS origin, including a non-default port when applicable. Supply the origin without a
path or trailing slash. This setting includes the existing checksum-pinned facade
assets. Invoke the existing Axon source entry point
`apps/axon-web/src/services/facade-client.ts` from that origin with a user-approved,
fully qualified table name and explicit snapshot version.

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
used to compare table identity. The proxy keeps storage credentials server-side
and serves the bytes through the range route.

On expiry the worker can renew once through the same plan route using the same
request ID, table, and version. This requires the same table ID and root. Return
a denial for withdrawn access and reserve `grant_expired` for an expired grant.
The worker publishes Arrow IPC only after the pinned query finishes successfully.
A denied read, denied renewal, or invalid ETag or range yields no IPC. Withdrawal
is enforced on proxy requests, including renewal.

## Loopback fixture

From `apps/axon-web`, with its dependencies and Playwright Chromium installed, run
`node --experimental-strip-types --test tests/private-delta/turntable-preview.test.mjs`.
The fixture serves the checked-in Snappy Delta table at version 0 through the
loopback proxy. It calls the entry point above and checks the decoded aggregate,
the exact plan and object requests, changed ETag rejection, withdrawn access
with zero IPC, and origin rejection in the worker. It uses the checked-in facade
assets and a synthetic session.
