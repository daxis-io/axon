# Local Ballista container and kill proof

The pull request job builds the release guest from the checked-out source. It
builds the same scan WASM as the adapter proof and runs the real Runner,
authority, gate and ResultReader with local Wrangler. The scan Worker lives in
a distinct Wrangler process. A test-only Worker transport connects the two
loopback listeners. The guest itself uses the Container's real outbound HTTP
intercept at the fixed private hostname and receives the real GuestGate.

The Wrangler dependency pin and lockfile came from #352 at
`4848256affcaf45fc818d7ba22b65b7a6c5acf09`. The raw TCP witness in `probe.c`
comes from that revision's `rehearsal/probe.c`, with the old launcher removed.
The Docker image, Wrangler settings, and proof runner are specific to the
current guest and Runner. Local CI builds the image without pushing or
publishing it.

## Proof boundaries

- Wrangler enables outbound interception with Internet disabled. A direct
  bridge container proves the local witness is reachable, then the same probe
  in the guest network namespace runs with the guest's user and must fail.
- A bind checkpoint checks the live process, its environment and its Docker
  image layers. It applies and verifies the 4 GiB cgroup limit and a quota of
  half a CPU before letting bind proceed. It observes the scratch filesystem,
  free space, ownership and mode. This cannot qualify the hosted 8 GB disk.
- Each group enumerates its case names in `matrix.mjs`. The real request
  checkpoints and debugger source locations must be reached. The debugger
  attaches to release code built with line tables. It does not inject an
  environment override or change the executable. A missing breakpoint is a
  failure.
- Runner/authority and scan failures kill the corresponding workerd process.
  Wrangler restarts it under the same supervisor. The independent Docker
  journal checks for surviving guests and restarts even if the Runner loses
  track of the process.
- There is no guest process to kill at the two pre-start checkpoints. Those
  rows run only with the Runner/authority and scan process victims. For an
  admitted, never-started job, a lost submission reply also means the
  launcher has no token to retry.
- The authority must durably debit an authorized storage operation. Raw
  requests that are refused, arrive after STOP, or lose contact before the
  debit are not authorized operations. The proof compares recorded debit
  transitions with persisted per-job totals and limits.
- During a staged upload the scan stage has already completed. A killed
  idle scan process can allow a valid publication after recovery. A killed
  guest before commit must leave the result invisible.
- The job uses emulated storage and Docker's local behavior. It cannot
  qualify managed-runtime placement, split-brain or restart-survival
  guarantees, late provider starts, real R2 conditional PUT behavior,
  provider subrequest limits, Worker CPU and memory limits, or billing.
