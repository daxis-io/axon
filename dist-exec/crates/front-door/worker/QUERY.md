# Private query Worker

`src/query-worker.js` runs the pinned compact Delta engine inside a Cloudflare Worker.
It is experimental: nothing deploys it, and it answers one fixed query,
`count-sum-v1`. It has no HTTP handler, storage binding or credential.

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

`int64` values cross as decimal text, never as a JavaScript `Number`. A failed query returns no rows.

The engine's sums wrap: `BIGINT` at 64 bits and `DECIMAL(38, 0)` at 128. This query sums int64
values as decimals. Fewer than 2^63 of them total less than 2^126, so the sum is exact. The
Worker checks the admitted snapshot's [row bound](SNAPSHOT.md#supported-snapshots), then checks that the total fits int64.

Only rows with `v = 42` count. A null `v` does not match. A null `id` in a matching row
is an error, because `COUNT(*)` would include it and `SUM` would not.

| Code | Meaning |
| --- | --- |
| `invalid_request` | Malformed request, unknown query or parameter |
| `snapshot_mismatch` | The descriptor or reply does not match its pin |
| `manifest_mismatch` | The log or active files do not match the manifest exactly |
| `unsupported_table` | The table is outside the supported profile |
| `unsupported_file` | A Parquet footer is malformed or its layout is unsupported |
| `schema_mismatch` | The Delta schema or a Parquet file's schema is not the expected one |
| `object_changed` | A file's length or SHA-256 differs from the manifest |
| `read_denied`, `read_failed` | The host's reader refused, failed or found the wrong size |
| `resource_limit` | The manifest exceeds 16 MiB or 512 objects, or a Parquet footer 1 MiB |
| `null_value` | A value the query needs is null |
| `overflow` | A value does not fit its declared column |
| `engine_failed` | Any other engine or result fault, without its text |

Cancellation and refused release come from the dispatcher instead. Cancelling refuses further reads,
ends the Worker's wait for a pending one and discards the result. **It does not stop WASM that is already
computing, or a storage read that the host has already started.** The host's `read` receives the signal.

Snapshot admission is shared by all queries. Each query supplies its own parameters, schema, SQL
and result columns, and its own checks before and after the engine runs. A query that depends on
more, such as unique IDs across files or one currency, must add those checks.

## Limits

Each request gets a fresh engine instance. Files are held whole, up to 16 MiB and 512 manifest
objects per query. Overlapping queries share the isolate's 128 MB, so the host must limit concurrency.

The compact engine cannot read Zstandard-compressed Parquet. Such a file fails with `engine_failed`.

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
AXON_QUERY_ENGINE_DIR="$ENGINE_DIR" node --test test/query-worker.test.mjs
```
