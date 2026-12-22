# Private scan stream v1

`POST /v1/scan-stream` is opt-in (`ENABLE_SCAN_STREAM=1`) on a private
Worker with a configured STOP authority. The trusted submitter sends
`x-leaf-shared-secret` and a JSON body of at most 1 MiB. Keep the endpoint
on a private listener or service binding. The credential belongs only in
the header.

The body has three fields:

- `identity` contains `job`, `stage`, `stage_attempt`, `task`, `task_attempt`,
  `scan`, and `slice`. The job is 1 to 128 ASCII letters, digits, hyphens
  or underscores. Task and scan use unsigned 64-bit integers. The other
  numeric fields use unsigned 32-bit integers.
- `remaining_ms` is an unsigned 64-bit relative allowance. The host
  computes it from its query deadline before sending and applies the
  same absolute deadline to its own permit, connection, and read.
  The Worker counts from handler entry, clamps by the configured lease
  and task limit, and checks expiry before and after range I/O.
- `task` is an existing V1 or V2 row scan task. Its attempt must match
  `identity.task_attempt`. Aggregate and output partitioning must be
  null. Use at most 128 row groups across all files. File and DV
  locations must resolve strictly below the task root. The configured
  TABLES prefix must contain that root. The Worker checks STOP again
  before every table GET and before emitting success.

## Response

Successful ingress returns HTTP 200 with
`Content-Type: application/vnd.axon.scan-stream.v1` and
`Cache-Control: no-store`. The body is a sequence of binary frames.
Each frame is a one-byte tag, a four-byte little-endian unsigned
payload length, and exactly that many bytes. Lengths are at most
4,194,304. HTTP chunks have no framing significance.

| Tag | Payload |
| --- | --- |
| 1 | One complete Arrow IPC stream with the schema and no batches |
| 2 | One complete Arrow IPC stream with the same schema and exactly one nonempty batch |
| 3 | UTF-8 JSON with `identity`, `rows`, and `batches` |
| 4 | UTF-8 JSON with `identity` and `code` |

The schema arrives first, followed by zero or more batches and exactly
one final success or failure. Arrow IPC uses the default Arrow 60 stream
writer (uncompressed, IPC metadata V5). Each Arrow IPC payload includes
its own end marker. A zero-column batch carries its row count in Arrow
IPC metadata. An empty result has zero batches. The task's
`max_output_bytes` caps cumulative schema and batch frames, including
their five-byte headers. The small final control frame has a separate
bound from its fixed fields.

A result is complete only after the client has verified the schema,
identity, unsigned 64-bit batch and row totals, and clean EOF after
tag 3. Treat all rows as provisional until then. Short reads or EOF
without a final frame are truncation. Wrong identity, counts, schema,
frame ordering, or bytes after a terminal frame are protocol errors.
HTTP keep-alive and redirects provide no success signal.

The only retryable application outcomes are HTTP 503 with error `busy`
and tag 4 with code `storage_unavailable` (a structured, temporary R2
binding error). Transport reset and truncation can be retried at the
task layer. Other failures are terminal. Tag 4 terminal codes are
`storage_error`, `invalid_task`, `limit_exceeded`, `corrupt`, `stopped`,
`stop_unknown`, `deadline_exceeded`, and `internal`. Pre-stream
refusals use the existing static Worker JSON error shape. Error text,
backend paths and headers are never forwarded as diagnostics.

The body drives the scan. There is one in-flight encoded frame in Rust,
with backpressure from the response stream, and no detached scan
producer. The isolate permit stays with the body until EOF, failure
or cancellation. Expiry cannot reclaim a live stream's slot. Reads
already issued to R2 may settle after disconnect, but the dropped
body issues no new reads.
