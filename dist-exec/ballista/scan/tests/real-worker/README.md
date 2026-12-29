# Local real Worker proof

The pull request job builds the existing non-local-stop Worker. It uses local
workerd and emulated R2. The named STOP service runs the production STOP
handler against its own emulated R2 binding. The Rust process uses the normal
host, codecs, runner and Kernel planner. A test-only S3 URL handler maps the
fixture object keys to a local directory. The SQL oracle opens the separate
file-URL path with Delta Kernel and queries the rows with native DataFusion.

The loopback proxy observes complete batch frames and request identities.
Faults are at the proxy, workerd process or R2 binding. A 423 reply is produced
by the real STOP service, not synthesized by the proxy. Its binding gets the
test STOP marker only after a data frame is observed.

## Paired local SQL measurements

The functional suite prints one `local_sql_pairs` JSON line after adaptive parity passes.
For each SQL query it runs native first, then repeats with Ballista first. Both use
`multi-rg-dv` version 1, read both columns and collect all rows. Each native sample opens
the Delta snapshot again, decodes it to a fresh in-memory table and runs DataFusion.
Each Ballista sample starts a trusted query, uses one scan slot on the already running
local Worker, and finishes the host. Timing excludes fixture provisioning, control calls
and result comparison. The fixture and process caches have already seen other queries.

The report requires identical typed schemas and row multisets across both paths and both
orders. Every Worker request must have a matching receipt and the recorded GETs must match
the Worker counter delta. A busy response, retry or reused job ID fails the trial.
Use individual microsecond samples to inspect small-query overhead. Two pairs in a test
build cannot estimate percentiles or decide production routing. Durable result publication,
hosted startup, provider cost and the native Axon front door are outside this measurement.

### File and scan-slot scaling

The `functional` and `memory` commands each run `real_worker::paired::scaled` once
against a fresh three-slot local Worker. The PR memory job reuses its optimized
test executable in a separate process after checking the RSS caps. The new child
does not inherit the RSS sampler or the per-case allocator override. Compare
paths within each job. Separate runners and unverified cache state prevent
attributing cross-job differences solely to compiler optimization. The manual
`full` memory matrix keeps its existing scope.

The generated v0 Delta tables have one row group per file and
consecutive 64-bit IDs. The small tier has 8 files of 4,096 rows. The larger tier has
32 files of 32,768 rows. Each query groups by ID modulo 256 or joins that key to a
256-row dimension table and groups by region. The closed-form group counts and sums
are checked independently in addition to exact schema and row parity.

Each tier and query emits one `scaled_sql_pairs` JSON line. The four trials use host
scan limits of 1, 3, 3, 1 in that order, alternating which path goes first. Native
DataFusion uses three target partitions. The Ballista host has three virtual cores,
one slice per task and adaptive planning disabled. The local proxy records one entry
per request and checks the planned file URLs and row counts against the generated set.
`proxy_peak` is the largest number of overlapping HTTP requests observed at the proxy.
It does not establish simultaneous CPU use. `worker_bytes` sums the final receipts'
fetched bytes. The Worker counter independently checks their total table GET count.
The comparison excludes fixture creation, control calls and verification. The native
path reads local files and the Worker uses local emulated R2. The two observations
per slot count describe this fixture and test build only.

### Direct DataFusion and Ballista on the same Worker

Both PR jobs also run `real_worker::paired::matched` in a new child with its
own three-slot Worker. Each trial compares two fresh query plans. Direct
DataFusion binds the private HTTP runner to the admitted physical Delta
scans inside the test process. A synthetic task identity distinguishes each
query and scan slice. Ballista uses the existing trusted host, one slice per
task, and its scheduler and executor. Both paths use three target partitions,
the same snapshot planner over local metadata, identical SQL and one shared
Worker and emulated R2 TABLES binding for Parquet. The local-file oracle runs
separately for correctness and is outside these timings.

Each `shared_worker_pairs` JSON line holds eight ordered pairs for one query
and scale. Limits are 1, 3, 3, 1, 3, 1, 1, 3. Direct goes first on even
zero-based pair indices. The report requires exact schemas and row multisets,
closed-form group totals, the expected input files and row counts, complete
attempt receipts, and equal positive scan counts, table GETs and fetched bytes
within each pair. A query with a busy response or retry fails the run.

Timing starts at query setup and ends after result collection and cleanup.
Direct uses the test runtime. Ballista includes host startup, staging, result
transfer and teardown. Time differences include all of these choices. Warm
state is uncontrolled. Four observations per slot give a local crossover
check only. Concurrent queries, hosted storage and durable publication costs
require separate experiments. The benchmark adds no production routing.

## Bounds

- A normal test query has 75 seconds. Local control and frame barriers have
  20 seconds each. A busy-cancel test has a two-second cleanup watchdog and
  the busy-deadline test gives the query 1.5 seconds.
- The test gives host shutdown 12 seconds and a stalled in-flight scan a
  three-second query deadline. The stalled-planner case has a
  1.5-second query deadline and a four-second cleanup watchdog. The following
  query gets five seconds to acquire the host and Worker slots and finish.
- Cancellation cases use the normal 75-second Worker task limit and pause at
  the loopback proxy. The following query has a five-second proof bound, so
  expiry alone cannot free the slot. After releasing the pause, the test
  waits 150 ms and compares GETs against the following query's final receipt.
  Busy tests use one host scan permit across the wait.
- The RSS assertion is **175 MiB** for a plain staged projection on Linux
  glibc with `MALLOC_ARENA_MAX=2`, with up to three configured and observed
  concurrent scans, frames between 3.5 and 4 MiB, and a paced result reader. Linux `VmHWM` measures the isolated native test process, including
  its scheduler, executor, IPC decode, result delivery and test driver.
  workerd and the proxy are outside that process. Scratch high-water is
  sampled every 25 ms and when the consumer reads a result batch.

The hosted constructor and hosted deployment are separate work.

## RSS diagnosis

The original 175 MiB was a provisional CI ceiling introduced with the 720 MiB
fixture. It made the payload over four times the ceiling. It was not a budget
derived from the live allocations of the host or Ballista.

The pull request memory job checks 360 and 1440 MiB with three concurrent
scans. The on-demand workflow adds the 720 MiB concurrency sweep, runs each
three-scan point three times, and checks growth. Both compile the native
test binary with the optimized Cargo release profile and line tables, and
start a fresh host process with `MALLOC_ARENA_MAX=2` at each point. Each file has
the original 1,024-row near-4 MiB frame, now containing seeded random binary
payloads. Sampled scratch must reach at least 95% of decoded payload bytes.
The memory query gets a 180-second deadline.

Calibration run 51208756003 had default-glibc maxima of 214, 238 and 231 MiB
at 360, 720 and 1440 MiB. Two arenas reduced the 720 and 1440 MiB peaks to
118 and 115 MiB. The CI bound applies to that two-arena profile, which the
launcher must set before process startup. There is no allocator setting
inside the query host.

The 175 MiB bound budgets 90 MiB for the warm base (roughly 20 MiB cold,
65 MiB residency gained as code and libraries run, and 5 MiB persistent
anonymous state), 12 MiB per scan for the near-4 MiB wire frame, a possible
decoded copy and staging work, 24 MiB for Flight and result queues and
their working buffers, and 25 MiB of margin for allocator retention, plan
metadata and scheduling overlap. These are budgeting allowances rather
than individual allocator measurements. On the calibration runs, both
two-arena peaks left over 56 MiB of headroom.

The on-demand job compares the maximum of three 3-scan samples at each size and rejects
a rise of more than **16 MiB** at either doubling. The bounds are for plain
projections only. Shuffle disk use scales with the result. The 175 MiB
process ceiling and the approximately 1,441 MiB of scratch at the largest
point fit within 4 GiB even if all that scratch is resident as page cache.
This is not a measurement of cgroup memory or a bound for joins, sorts or
large groupings.

The job retains JSONL at 25 ms intervals. It records Linux `VmHWM`, anonymous,
file and shared RSS, DataFusion client and executor pool reservations, and
scratch high-water. Idle, planned (before scheduler startup), first result,
new high-water, and query-end samples also record `smaps_rollup` and glibc
arena totals. Arena bytes minus free bytes plus allocator mmaps is an estimate
that includes allocator overhead. The post-query `malloc_trim` sample isolates
some retained free pages after the peak has already been recorded.

The normal pull request job runs the seven main tests, the disconnect
control and ten shutdown iterations. The on-demand job exercises the
shutdown and slice/SQL refusal cases 50 times. Both capture backtraces
for unexpected panics. The full proof passed on `a8a01258` in
[run 51214762285](https://github.com/daxis-io/axon/actions/runs/51214762285).
