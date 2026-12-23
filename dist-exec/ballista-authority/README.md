# Ballista job authority

Bind only the five private entrypoints. No other Worker may bind the
authority's Durable Object. The Worker carrying these entrypoints owns
`AUTHORITY`, `SCAN`, the R2 bindings `METADATA` and `RESULTS`, and the
`LEAF_SHARED_SECRET`. Its default HTTP handler returns 404.

| Entrypoint | Caller | Operations |
| --- | --- | --- |
| GuestGate | Query container | Bound job routes below |
| Operator | Verified operator | open, stop, overview |
| Runner | Trusted launcher | submit, status, cancel, fail, confirmStopped, overview |
| ResultReader | Download service | describe, read |
| StopStatus | Scan Worker | GET https://stop.internal/v1/status |

A new authority starts closed. Reservations are permanent. The Runner gets a
token on the first successful submission, binds the guest to its job and boot ID,
and owns physical shutdown. It calls `confirmStopped` only when the container
cannot run that job again. The slot reopens on confirmation or at deadline plus
two minutes. Two unconfirmed jobs block admission. Use schema version 2 storage
for this revision. Earlier draft stores are refused because their jobs have
different spend limits.

## Guest routes

Send `x-axon-job`, `x-axon-attempt` and `x-axon-boot` on every request.

- `POST /v1/bind` takes an empty body.
- `POST /v1/scan-stream` accepts up to 1 MiB of opaque bytes. The gate supplies
  the leaf secret. The upstream status, content type and stream are preserved.
  Upstream replies carry `x-axon-debited: 1`, including a busy reply from the
  scan Worker.
- `GET /v1/metadata/object?key=...` reads a file in
  `<TABLE_PREFIX>/_delta_log/`, optionally with a single closed byte range.
  Each response is limited to 8 MiB.
- `GET /v1/metadata/list?prefix=...` lists that exact folder, at most 1,000
  direct names. Pass an optional `cursor` from the previous page.
- `PUT /v1/parts/<number>` accepts up to 8 MiB with the `x-axon-sha256` header.
  A paid unit covers a create-only PUT and at most one read-back. The gate
  checks the attempt again before a read-back and before recording.
- `POST /v1/publish` takes JSON `{ count, totalBytes }` and `POST /v1/fail`
  takes JSON `{ reason }`.

A gate-generated `503 busy` spends nothing. A `409` carries a final authority
refusal. A send with an uncertain reply yields `502 upstream_unavailable`;
retrying spends another unit. The durable debit is the send authorization
boundary. A send already authorized can reach its provider after concurrent
STOP. Recording and publication are fenced separately.

The slot caps are two simultaneous uploads and four result reads per Worker
instance. A timed-out PUT retains its slot while the underlying send is pending.
The download service maps the reader's RPC `busy` to HTTP 503 and supplies
verified owner identity. Publishing freezes a manifest of 1 to 128 parts.
Each job can spend 256 scan, 100 metadata and 160 upload units.

## STOP and hosted dependencies

Set `STOP_ROOT` to the scan Worker's exact output root. StopStatus checks the
authority on each call, fails closed after 750 ms, and returns no-store.
An unbound or finished job returns 423. A scan carries no job identity on its
STOP checks, so a leftover scan can resume reads under a successor until the
old scan's 120-second lease ends. It uses its original paid and capped reads.

Join this Worker only after #355's scan stream route enforces a ceiling of 256
table GET attempts per scan, counting failures before the STOP check, and
consults StopStatus before each read. This suite uses a fake scan Worker.
Rerun #363 on the resulting hosted WASM stack. For disconnect signaling use
a Worker compatibility date of at least 2026-11-17 or `enable_request_signal`.

## Cost gate

`test/price.test.js` records the official rates and verification date and
prices the bounded job workload without included usage. This snapshot
requires 40,602,400 micro-dollars ($40.602400) per job. The profile assumes
Standard R2, at most one billing month of result retention, a standard-1
container for up to 1,020 seconds, and deployment CPU limits of at most
30,000 ms for the gate and scan Workers. It prices each modeled Worker
invocation, including STOP, at that CPU limit. It also reserves four additional
STOP calls per scan, 32 control-plane calls per job, and storage overhead.
Verify those ceilings and a result lifecycle that completes deletion within
the priced 30 days before approving pilot spending. Until that deadline is
verified, the storage term has no established upper bound.

The reservation covers the modeled paid workload at marginal rates.
Account-level billing rounding, recurring control traffic, arbitrary invalid
traffic, unbounded result downloads, retained authority data after the priced
month, and leaked containers require separate operational controls.

Run `npm ci --ignore-scripts --no-audit --no-fund`, `npm run lint`, and
`npm test` in this directory. Tests use loopback Workerd, local R2 and SQLite,
a full named case manifest, and 23 guard mutations.
