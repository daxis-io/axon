# Snapshot admission for private queries

`src/query-snapshot.js` decides whether a pinned Delta snapshot may reach a query engine. It is
experimental and nothing deployed uses it.

* `admitManifest(descriptor)` checks the manifest's shape and limits before any read: at most 512
  objects and 16 MiB in total.
* `loadSnapshot(snapshot, read, schema)` reads and verifies every file, including any an engine
  would skip. `read(path)` resolves to a `Uint8Array`, or `null` when access is denied. At most
  four reads run at once, and none starts after a failure. `schema` lists the expected columns
  in order, as `{ name, type }`. The type is `long`, `date` or `string`.

The caller must already have checked the descriptor against its pin. Every refusal is a
`QueryError` with a `code`.

## Supported snapshots

Anything outside this profile is refused:

* One JSON commit for every version from 0, and no checkpoints.
* Only `protocol`, `metaData`, `add` and `commitInfo` actions. The first two appear once, in
  version 0. Removed files and deletion vectors are refused.
* Reader version 1 and writer version 1 or 2, with no table features, column mapping or partitions.
* Active files that match the manifest exactly, with no extra or missing file.
* A Delta schema with exactly the expected columns.
* Parquet files that themselves hold exactly those columns: signed 64-bit integers, 32-bit integers
  annotated as dates, or byte arrays annotated as text. An engine may otherwise cast values or fill missing columns with nulls.
* Parquet repetition that matches Delta nullability: optional for a nullable column and required
  for any other. A file that stores a nullable column as required is refused, although Delta allows it.
* Uncompressed, Snappy, gzip or raw LZ4 column chunks.
* A footer of at most 1 MiB, and column chunks that lie inside the file, do not overlap, name the
  schema column at their position and do not claim more rows than they could hold.

`maxRows` is an upper bound on the rows a query can read. It relies on those separate chunks, on
each page taking at least one byte, and on the format's limit of 2^31 - 1 values in a page.

## Trust boundary

The pin proves that these are the bytes the host granted. Admission refuses unsupported or
inconsistent snapshots as far as the Delta log and Parquet footers show. It does not read page headers
or check statistics, so it does not defend against a writer whose pages or statistics contradict its
own footer. Such a snapshot can give a wrong answer. Whoever grants the snapshot must have validated it.

Run `node --test test/query-snapshot.test.mjs`. It needs no engine.
