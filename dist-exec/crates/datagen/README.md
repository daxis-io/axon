# axon-dist-datagen

Generate a reproducible Delta fixture for dist-exec and a streaming oracle that does not
scan the resulting files. Identical resolved config and seed produce identical objects
with the locked writer versions, independent of the destination. The table UUID derives from the seed, fixture configuration,
and resolved row and file counts. Transport permissions are excluded from the manifest. The timestamp and
physical names in the log are deterministic, not provenance about when the run occurred.

From `dist-exec/`:

```sh
cargo run --locked -p axon-dist-datagen -- --help
cargo run --locked -p axon-dist-datagen -- file:///tmp/axon-tiny \
  --rows 2000 --files 4 --row-group-rows 50 --shape nested \
  --mapping id --partition-by region,bucket --delete-percent 20 \
  --skew zipf --remove true --checkpoint true
crates/datagen/scripts/smoke.sh
```

Use a new, empty prefix. Files are created only if absent. The manifest is written
last. A failed write can leave a partial prefix without a manifest. Start over with a
fresh prefix. The generator does not delete or overwrite anything.

## Qualification presets

| Preset | Active Parquet target | Active files | Physical rows (approx.) | Shape and stress |
| --- | ---: | ---: | ---: | --- |
| `smoke-1g` | 960 MiB | 30 × 32 MiB | 2,986,619 | Narrow, uniform, unmapped, 1% DV |
| `q-10g` | 10 GiB | 1,280 × 8 MiB | 11,925,942 | Wide, uniform, name mapping, region partition, no DV |
| `q-100g` | 100 GiB | 800 × 128 MiB | 366,968,856 | Nested, Zipf, ID mapping, region partition, 20% DV, remove and checkpoint |
| `q-1t` | 1 TiB | 8,192 × 128 MiB | 3,838,935,868 | Narrow, Zipf, name mapping, region and bucket partitions, 1% DV, checkpoint |

Amounts are active Parquet bytes, excluding DVs, the log, and the tombstoned
file. The generator estimates rows from a small Parquet probe in memory using the
same writer settings as the fixture. Per-file footer and row-group overhead make
byte targets approximate. The manifest reports actual counts and bytes. The
local preset leaves headroom for DVs and logs under the hard 1 GiB output cap.
The smoke script requires 12 GiB free, builds before generating, compares
all three groupings (bucket, key, region) with the oracle through the in-process harness, and deletes its
temporary directory on exit. It prints generation time, scan time, tasks, fetched
bytes, and row and byte throughput per query. A disk-space skip exits nonzero unless
`SMOKE_ALLOW_SKIP=1` is set. The larger default plans are remote-only.

## Knobs

- `--seed`, `--rows`, `--target-bytes`, `--files`, `--target-file-bytes`, and
  `--row-group-rows` control reproducibility and layout. `--rows` is exact and
  discards the preset's byte target unless `--target-bytes` is also given. Explicit
  file count wins over target file size. With both rows and bytes, bytes choose
  the automatic file count rather than changing the exact row count.
- `--encoding snappy` selects Snappy with dictionary encoding enabled (the q-* default).
  `--encoding uncompressed` disables both (the smoke default). q-10g uses 2,048-row
  groups to give its small files multiple scan tasks.
- `--payload-bytes N` sets the high-entropy binary payload width (default 256).
  Increasing it increases full-row scans and reduces the number of rows at a fixed
  byte target. Queries projecting only keys and IDs can skip the payload column
  chunks, so active Parquet size and fetched bytes measure different things.
- `--shape narrow|wide|nested` chooses the 10-column base schema, 106 columns, or
  the base schema plus a struct, list and map. All shapes include timestamps, a
  Decimal128(28,4), low-cardinality strings, and a high-entropy binary payload.
- `--partition-by bucket,region` chooses either or both generated partition
  columns. Use `none` to clear preset partitions. `--mapping none|name|id` changes
  the Delta field metadata and Parquet names and field IDs.
- `--delete-percent N` deletes exactly `floor(physical_rows * N / 100)` rows.
  Files with at least two deletes include both ends of the file, so multi-row-group
  files exercise positions across groups. Most DVs are persisted UUID-relative
  (`u`), with every sixteenth file starting at index 1 using inline (`i`) runs
  when it has deletes. Files at indices 0, 16, … have a dedicated DV object.
  Other persisted vectors share packs of up to four, each with its own log offset.
- `--skew uniform|zipf` sets the `key` distribution over 256 keys
  (Zipf with weights proportional to 1/rank). `--null-percent N` controls the
  sampling rate of nullable values. IDs, payload and group keys are not nullable.
  `--float-edges true|false` toggles NaN and negative zero.
- `--remove true|false` adds one small file in version 0 and tombstones it in
  version 1. The tombstone's fixed deletion timestamp is 2099-01-01 UTC so
  checkpoint reconciliation retains it reproducibly. `--checkpoint true|false`
  writes a classic Parquet checkpoint of the final version and a Kernel-generated
  `_last_checkpoint` hint, including its live Add count. Both objects use
  create-only puts and count toward the local byte cap. If either write fails or
  Kernel does not produce the hint, generation leaves the manifest unpublished.
  Parquet files are limited to 256 MiB each. Generation
  reuses a single pre-sized Parquet buffer for create-only object-store PUTs.
  Log and manifest metadata scale with file count.

Library callers can use `Config::from(Preset::Smoke1g)` and override the same
fields before calling `generate(&url, &config).await`.

### Local file-count memory check

With seed 42, the default smoke schema and 60,000 physical rows per file, the
four-file and forty-file fixtures contained 80,849,050 and 808,477,378 active
Parquet bytes respectively. macOS `/usr/bin/time -l` reported the following
peak memory footprint for each fresh generator process (decimal MB).

| Writer | 4 files | 40 files |
| --- | ---: | ---: |
| Per-file Vec at `7541952` | 108.5 MB | 743.2 MB |
| Reused pre-sized Vec | 51.3 MB | 55.0 MB |

To repeat, run the debug binary under `/usr/bin/time -l` with
`--files 4 --rows 240000` and then `--files 40 --rows 2400000`. Use an empty
`file://` directory for each process and delete the first fixture before the second.

## Oracle manifest

`datagen-manifest.json` has `format_version`, `seed`, resolved `config`,
`snapshot_version`, `physical_rows`, `live_rows`, and `parquet_bytes`.
`files` lists active paths, exact Parquet bytes, physical and deleted rows, Delta
partition values keyed by physical name, DV storage type, and persisted DV path if
any. `removed_files` reports the optional tombstoned file separately.

`columns` is keyed by logical top-level name. `count` is the non-null count and
`null_count` is the live null count. Numeric `sum`, `min`, and `max` are strings
so that values wider than JSON-safe integers stay exact. Decimals use their
fixed scale. Floats use total order for min/max, sum propagates NaN, and the
manifest records `nan_count` and `negative_zero_count`. Float columns also report
`finite_sum`, `finite_min`, and `finite_max` over finite live values when present. Other types and
all-null numerics have null numeric aggregates. `group_by_bucket`,
`group_by_key`, and `group_by_region` contain `COUNT(*)` and `SUM(id)` as
`count` and `sum_id`. All oracle fields describe live rows only.

## R2/S3 (after approval)

Pass an empty prefix and set credentials through standard AWS environment variables.
The store must support listing plus conditional create. No cloud smoke is needed
for the local checks.

```sh
export AWS_REGION=auto
export AWS_ENDPOINT_URL_S3="https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
export AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false
# Supply AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and, if applicable, AWS_SESSION_TOKEN.
cargo run --release --locked -p axon-dist-datagen -- \
  "s3://${BUCKET}/qualification/${RUN_ID}/q-10g" --preset q-10g --allow-remote
```

For AWS S3, set the AWS region and leave `AWS_ENDPOINT_URL_S3` unset. Use
`q-100g` or `q-1t` only for the corresponding approved lane. The library also
requires explicit `Config::allow_remote` before it constructs a non-file store.
