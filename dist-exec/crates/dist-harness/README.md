# axon-dist-harness

`run_query(table_uri, request, options)` plans one pinned scan, executes its tasks through the native leaf with bounded concurrency, and returns the reduced Arrow batch and scan metrics. Both `Placement::Leaf` and `Placement::Native` use the same native leaf in milestone 1. Fault injection names task ids to fail on the first attempt or deliver twice; a failed attempt is retried once, and duplicate successful payloads must match.

The oracle tests load the kernel's native `Scan::execute` rows into DataFusion 56. Floating sums and averages depend on reduction order; integer and decimal results are exact. The residual `IN` implementation uses SQL null semantics, while the kernel's own `IN` is null-tolerant; the oracle applies SQL filters to the kernel's unfiltered scan.

The local synthetic qualification creates Parquet files with row groups and deletion vectors, compares grouped and wide scans to that oracle, and reports task count, bytes fetched, peak leaf buffering, and wall time:

```sh
cargo shared run -p axon-dist-harness --example qualify
cargo shared run -p axon-dist-harness --example qualify -- --files 16 --rows 10000 --row-group 1000 --width 1024
```

`--files`, `--rows` (per file), `--row-group`, and `--width` accept positive integers. The default is intentionally small. These local measurements do not qualify remote execution or production performance.
