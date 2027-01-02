# Private query Worker

`src/query-worker.js` runs the pinned compact Delta engine inside a Cloudflare Worker.
It is experimental: nothing deploys it, and it answers two fixed queries,
`count-sum-v1` and [`orders-revenue-v1`](#orders-revenue-v1). It has no HTTP handler, storage binding or credential.

The host calls it through [`dispatchPinnedRead`](PRIVATE.md#pinned-read-dispatcher-for-service-bindings)
in the default JSON format, using three helpers from `src/query-contract.js`:

* `authorizedReader({ objects, bucket, prefix, authorize })` makes the host's reader for one
  grant. Take every argument from the grant, never from the request. It returns `null` for a path
  outside the grant or a denied read, and cancels an object whose stored size is wrong
  before buffering it.
* `queryExecutor(env.QUERY, read)` is the `executor` argument. The reader stops working when the
  query settles.
* `verifyQueryReply(reply, { descriptor_sha256, query })` belongs in `verify`. It returns the
  complete result or throws a `QueryError` with a `code`.

`prepare` returns exactly `{ descriptor, descriptor_sha256, query: { name, params } }`. Build it from
the grant. The Worker refuses any other field, including a company. The digest is the SHA-256 of
the descriptor as JSON with sorted keys and no spaces. The Worker uses
`descriptor.input_identity.delta_version` and `descriptor.objects` (`path`, `byte_size`, `sha256`).

`finish` must confirm that access is still allowed and that the grant's exact digest is still
current. `qualification/query-worker/host.js` is a small example.

Each request obtains its engine instance first, but the query runs only after the Worker has read and
verified every manifest file and refused tables outside a small profile. Admission does not
defend against a writer whose pages or statistics contradict its own footer: whoever grants the snapshot
must have validated it. See [snapshot admission](SNAPSHOT.md#trust-boundary).

## Results and errors

`int64` values cross as decimal text, never as a JavaScript `Number`. A `count` is a JSON integer of
at most 2^53 - 1, and a `date` is `YYYY-MM-DD`. A failed query returns no rows.

The engine's sums wrap: `BIGINT` at 64 bits and `DECIMAL(38, 0)` at 128. This query sums int64
values as decimals. Fewer than 2^63 of them total less than 2^126, so the sum is exact. The
Worker checks the admitted snapshot's [row bound](SNAPSHOT.md#supported-snapshots), then checks that the total fits int64.

In `count-sum-v1`, only rows with `v = 42` count. A null `v` does not match. A null `id` in a matching row
is an error, because `COUNT(*)` would include it and `SUM` would not.

| Code | Meaning |
| --- | --- |
| `invalid_request` | Malformed request, unknown query or parameter |
| `snapshot_mismatch` | The descriptor or reply does not match its pin |
| `manifest_mismatch` | The log or active files do not match the manifest exactly |
| `unsupported_table` | The table is outside the supported profile |
| `unsupported_file` | A Parquet footer is malformed or its layout is unsupported |
| `unsupported_compression` | A Parquet file uses a codec that the engine cannot read |
| `schema_mismatch` | The Delta schema or a Parquet file's schema is not the expected one |
| `object_changed` | A file's length or SHA-256 differs from the manifest |
| `read_denied`, `read_failed` | The host's reader refused, failed or found the wrong size |
| `resource_limit` | The manifest exceeds 16 MiB or 512 objects, a Parquet footer 1 MiB, the engine's result 4 MiB, or the reply 256 KiB |
| `invalid_source` | A row of the snapshot breaks a rule of `orders-revenue-v1` |
| `null_value` | A value the query needs is null |
| `overflow` | A value does not fit its declared column |
| `engine_failed` | Any other engine or result fault, without its text |

Cancellation and refused release come from the dispatcher instead. Cancelling refuses further reads,
ends the Worker's wait for a pending one and discards the result. **It does not stop WASM that is already
computing, or a storage read that the host has already started.** The host's `read` receives the signal.

Snapshot admission is shared by all queries. Each query supplies its own parameters, schema, SQL
and result columns, and its own checks before and after the engine runs. A query that depends on
more, such as unique IDs across files or one currency, must add those checks.

## orders-revenue-v1

Revenue by day for one status. `params` is exactly `{ start_date, end_date, status }`: two real dates of
the years 0001 to 9999, and text. The range excludes `end_date`. An end on or before the start selects
nothing. The status is compared byte for byte.

The table has exactly `order_id`, `day`, `status`, `currency` and `amount_cents`, in that order. `day` is a
`date`, `amount_cents` is a `long` and the others are `string`.

The rows are `day` (`date`), `total_cents` (`int64`) and `order_count` (`count`), earliest day first. Days without
selected orders are left out. A negative amount lowers its own day's total and counts as an order.

The Worker reads every row of the snapshot and checks these rules itself, including for rows that the
request does not select:

* No value is null, every currency is `USD`, every day is in the years 0001 to 9999, and no order ID occurs
  twice. Otherwise the answer is `invalid_source`.
* The exact total of each selected day, and of every `paid` day of the snapshot, fits int64. Otherwise
  the answer is `overflow`. Only final totals are checked, so the order of rows and files does not matter.

Source rules are checked before totals. The query has no filter, so statistics in the log or the files
cannot make the engine skip a row. The Worker still trusts that each file's pages match its footer.

A file that allows nulls in a column where the table does not gets `schema_mismatch` before the engine runs.

The request's status and dates never enter the SQL. The Worker does not know whether the snapshot
holds all of the company's orders. That is for whoever grants it to say.

## Limits

Each request gets a fresh engine instance. Files are held whole, up to 16 MiB and 512 manifest
objects per query. Overlapping queries share the isolate's 128 MB, so the host must limit concurrency.

The compact engine is built without Zstandard and Brotli. Only uncompressed, Snappy, gzip and raw LZ4 files
are accepted. Any other codec is refused with `unsupported_compression` before the engine runs.

A reply has at most 256 KiB, the dispatcher's limit, including the echoed query and digest. For
`orders-revenue-v1` that is about 12,000 days with one-digit totals, and fewer with longer ones. The engine may return at most 4 MiB of Arrow data to the Worker, where
that query takes one row for each pair of day and status in the snapshot, selected or not. Past either limit the
answer is `resource_limit`. These limits do not bound the engine's own memory: it holds every order ID
and every such pair while it runs. That memory has not been measured.

The suite reports the bundle size against Cloudflare's
[64 MiB uncompressed limit](https://developers.cloudflare.com/workers/platform/limits/#worker-size),
and WASM memory at the end of a query. That memory figure is **not** peak isolate memory: it
excludes compiled code, the JavaScript heap and file buffers. Startup time and memory on
Cloudflare have not been measured.

## Notices

The build writes the license texts this repository has: Axon, Delta Kernel (from the vendored copy)
and flechette. **The set is incomplete.** The engine's locked package list is `consumer/Cargo.lock` in
`poc/roeap-browser/kernel-candidate/receipts.tar.gz`, but neither it nor the engine archive has those
packages' license texts. They include delta-rs, DataFusion, Arrow, Parquet, object_store and
wasm-bindgen. No bundle is uploaded or deployed. Add the
missing texts for the locked packages before distributing one.

## Build and test

The engine comes from [`cloudflare.mjs`](../../../../poc/roeap-browser/size/cloudflare.mjs), which
needs its pinned Linux x86-64 Binaryen. Both commands check the engine's SHA-256.

```sh
npm ci --prefix ../../scan-leaf-worker
npm ci --prefix qualification/query-worker
node tools/build-query-worker.mjs "$ENGINE_DIR" "$NEW_OUTPUT_DIR"
AXON_QUERY_ENGINE_DIR="$ENGINE_DIR" node --test test/query-worker.test.mjs test/query-report.test.mjs
```
