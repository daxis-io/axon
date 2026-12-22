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
- Cancellation cases use a 2,500 ms Worker task limit. The finite Worker lease
  adds 250 ms. A following query may also wait for the next one-second busy
  probe. Busy tests use one host scan permit across the wait.
- The RSS assertion is **175 MiB** for a plain staged projection, on Linux,
  with three configured and observed concurrent scans, frames between 3.5
  and 4 MiB, and a paced result reader. The input produces 720 MiB of payload
  alone. Linux `VmHWM` measures the isolated native test process, including
  its scheduler, executor, IPC decode, result delivery and test driver.
  workerd and the proxy are outside that process. Scratch high-water is
  sampled every 25 ms and when the consumer reads a result batch.

The hosted constructor and hosted deployment are separate work.
