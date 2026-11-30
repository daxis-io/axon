# Test fixtures

Copied unmodified (checksum sidecar `.crc` files dropped) from
[delta-kernel-rs](https://github.com/delta-io/delta-kernel-rs), licensed Apache-2.0:

| Directory | Source |
|---|---|
| `table-with-dv-small`, `table-without-dv-small`, `with-short-dv`, `basic_partitioned` | `kernel/tests/data/` |
| `table-with-columnmapping-mode-name`, `table-with-columnmapping-mode-id` | `delta/` of `kernel/tests/golden_data/<name>.tar.zst` (checkout `f8106c55`) |

The multi-row-group table with deletion vectors spanning row groups is generated at test time
(`tests/splits_and_limits.rs`) with the parquet writer and a hand-written log and DV file.
