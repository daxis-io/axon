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
- The RSS assertion is **175 MiB** for a plain staged projection, on Linux,
  with three configured and observed concurrent scans, frames between 3.5
  and 4 MiB, and a paced result reader. The input produces 720 MiB of payload
  alone. Linux `VmHWM` measures the isolated native test process, including
  its scheduler, executor, IPC decode, result delivery and test driver.
  workerd and the proxy are outside that process. Scratch high-water is
  sampled every 25 ms and when the consumer reads a result batch.

The hosted constructor and hosted deployment are separate work.

## RSS diagnosis

The original 175 MiB was a provisional CI ceiling introduced with the 720 MiB
fixture. It made the payload over four times the ceiling. It was not a budget
derived from the live allocations of the host or Ballista.

The diagnostic job compiles the native test binary with the optimized Cargo
release profile and line tables for shutdown backtraces. It starts a fresh
host process per point: 360, 720 and 1440 MiB with three concurrent scans,
then 720 MiB at each smaller concurrency. Each three-scan point runs three
times. Two additional points start with `MALLOC_ARENA_MAX=2`. Each file has
the original 1,024-row near-4 MiB frame, now containing seeded random binary
payloads. Sampled scratch must reach at least 95% of decoded payload bytes.
The memory query gets a 180-second deadline.
The original ceiling remains a gate on the first 720 MiB, three-scan run.

The job retains JSONL at 25 ms intervals. It records Linux `VmHWM`, anonymous,
file and shared RSS, DataFusion client and executor pool reservations, and
scratch high-water. Idle, planned (before scheduler startup), first result,
new high-water, and query-end samples also record `smaps_rollup` and glibc
arena totals. Arena bytes minus free bytes plus allocator mmaps is an estimate
that includes allocator overhead. The post-query `malloc_trim` sample isolates
some retained free pages after the peak has already been recorded.

A separate native test process exercises shutdown and the slice/SQL refusal
cases 50 times, with forced backtraces for unexpected panics in any thread.
