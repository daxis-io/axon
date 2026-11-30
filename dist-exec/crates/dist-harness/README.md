# axon-dist-harness

`run_query(table_uri, request, options)` plans one pinned scan, executes its tasks through the native leaf with bounded concurrency, and returns the reduced Arrow batch and scan metrics. Both placements use the native leaf. Native tasks use the larger of their task limit and `HarnessOptions.native_max_buffered_bytes`. Retryable Io and Internal outcomes are retried up to `max_retries`; other failures end the query. Fault injection can fail the first range read or deliver duplicate results, including after a payload has been released.

The oracle tests load the kernel's native `Scan::execute` rows into DataFusion 56. Floating sums and averages depend on reduction order; integer and decimal results are exact. The residual `IN` implementation uses SQL null semantics, while the kernel's own `IN` is null-tolerant; the oracle applies SQL filters to the kernel's unfiltered scan.

The local synthetic qualification creates Parquet files with row groups and deletion vectors, compares grouped and wide scans to that oracle, and reports task count, bytes fetched, peak leaf buffering, and wall time:

```sh
cargo shared run -p axon-dist-harness --example qualify
cargo shared run -p axon-dist-harness --example qualify -- --files 16 --rows 10000 --row-group 1000 --width 1024
```

`--files`, `--rows` (per file), `--row-group`, and `--width` accept positive integers. The default is intentionally small. These local measurements do not qualify remote execution or production performance.

The example places deleted rows in different row groups and uses one row group per task. `peak_task_buffered` is the maximum leaf peak across tasks, including footer buffering; the leaf does not expose a separate data-only buffering metric.

DataFusion 56 differences required by the V1 contract: all NaN group keys are canonicalized together (DataFusion can distinguish NaN bit patterns); MIN/MAX canonicalize negative NaN to positive NaN and order all NaNs greatest; integer SUM overflow is an error rather than wrapping; integer AVG accumulates a checked Int64 sum rather than DataFusion's Float64 accumulation; decimal AVG for precision >= 26 uses a bounded Decimal128 leaf sum, while DataFusion can accumulate in Decimal256. The last difference needs a contract-level follow-up for large sums.
