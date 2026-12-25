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

## Results

The `joined` job runs the proof. It turns off Docker's restart policy for each
guest and changes nothing else about how the guest stops. Each case checks that
the policy is off and that Docker started the guest exactly once, or not at all
when the case ends before launch. A separate step runs the restart demonstration
described below.

`matrix.mjs` lists every case. A group completes only when each of its named
cases has passed, and `inventory.mjs` then compares everything that passed with
the whole matrix. A failed case is cleaned up so that the later ones still run.
Failures, and any follow-up query over 30 seconds, print a timeline that puts the
Runner's own view of its container beside Docker's events. Each fault case prints
the time from the fault to every later step, and how long the next query's
metadata requests took, how many were repeated and how many failed.

## How the evidence is checked

`evidence.mjs` holds the rules. They run after each case and again for every job
at the end of the proof.

- **Starts and exits.** Docker's event stream is the source. The expected start
  count holds until both Workers have stopped, so a late start fails a job that
  had already passed. Starts, kills and exits are matched by container ID, and a
  killed guest must show signal 9 and exit code 137. The proof fails if the
  event stream ends. After both Workers have stopped it waits for a marker
  event, so nothing earlier is still unread. Then every container start on the
  host must belong to a job, or its name must show that it is a helper, one of
  our network probes or another group's guest. The name comes with the event, so
  a container that is already gone cannot escape this.
- **STOP reads.** `observer.mjs` is a separate process that no case kills. Each
  STOP read goes through it and is recorded, with its job and scan, before the
  authority is asked. This adds one local hop inside the Worker's one-second
  limit. A gap, a different count or a 17th attempt fails the case, even when
  the scan failed.
- **Scan ends.** Every scan must have a final record under the run ID that its
  answer carried. The scan Worker records the end, and the gate separately
  records that it saw the last frame, before the guest can see it. The records
  are judged again after both Workers have stopped.
- **Scans that a fault cut off.** Only these may lack a final record, and process
  identity decides which they are. Each Worker process has its own instance ID.
  A scan records its run ID and its Worker's instance ID before it does any
  work, and each send names the gate's instance. The proof asks the victim for
  its instance ID just before the kill and checks that the replacement has a
  different one. The scan must have been open on that exact instance, not yet
  broken off or asked for again. If the scan Worker was killed, the gate must
  also have seen an answered stream break. A request that no scan Worker took is
  allowed only if it was sent before the replacement answered. When the guest
  ends, its open scans end with it, because each job has one guest.
- **Refused reports.** No fault and no timing excuses one. The observer keeps
  every scan start, STOP read or scan end that it refuses, with the job that the
  request names, and `evidence.mjs` fails that job. A refusal without a known
  job fails the group. A scan Worker that cannot record a start, or the end of a
  scan that never streamed, marks its answer, and the gate passes the mark on.
  So this cannot look like a request that no scan Worker took. Debits go to the
  witness in `run.mjs`, as do all reports from the authority, Runner and gate.
  Refusing one fails its job, or the group if there is no job yet.
- **STOP cases.** STOP must refuse a new submission at once. The authority's
  charges are read in the same turn that applies STOP, and they may not change
  after it. One charge with the guest's own credentials waits at that moment and
  is released right after; it must be refused with `not_active`. The guest must
  end with the expected code before the Runner destroys it. `batch--stop` also
  requires that the targeted scan was still reading, then read STOP and ended
  with `stopped`. A scan may start reads for about ten seconds after STOP; the
  check allows 13. The stop must be confirmed by the deadline plus two minutes.
- **The destroy is held back in STOP cases.** The Runner's destroy would be a
  second explanation for the guest's end. So the proof refuses it until the
  guest has exited, for at most 45 seconds after STOP. All STOP timings are
  measured this way. In `batch--stop` the Runner retries at its next alarm, which
  adds about ten seconds to the recorded stop. These cases do not show that a
  guest that ignores STOP is ended by force.
- **Reopening.** After STOP the service stays closed until the operator reopens
  it. The proof prints this as `operator-reopen` and names the next result
  `-after-reopen`. Only the other faults report `-recovery`.

The `checks` group breaks these promises on purpose. Each case passes only if the
proof reports the matching fault:

- a late second start, a late start for a job that never launched, and a start
  during shutdown whose container is gone before it can be inspected;
- a 17th STOP attempt, a lost STOP report, and a scan that finished before an
  unrelated fault but whose last STOP read and end record are both missing;
- after a real kill, a scan on the replacement Worker that breaks off without an
  end record while the guest's retry succeeds;
- after a real kill, a scan start on the replacement Worker that the observer
  refuses, and a refused debit report;
- a scan that ignores STOP, and an authority that accepts a charge after STOP;
- a lost Docker event stream.

`evidence.test.mjs` runs first in the same CI job. It sends unreadable reports to
the real observer and checks that the rules reject each kind under every fault,
including a refused start before the replacement was seen healthy. The `checks`
group cannot time that moment reliably.

## Local workerd restarts a failed guest

workerd 1.20261217.1, which Wrangler pins here, runs containers through Docker.
With its own settings, a guest that exits with an error can be running again when
the Runner confirms its stop:

1. workerd creates the container with Docker's `on-failure` restart policy and
   no retry limit (`server/container/client.rs`, `create_container`).
2. The guest exits with an error. Docker starts the same container again.
3. workerd reports the first exit through `monitor()` and marks the container
   as not running. `destroy()` then returns without contacting Docker.
4. The Runner sees a numeric exit code and `running === false`, so it confirms.

The authority and Runner need not have restarted. Once a guest has bound, each
restarted copy is a new boot and is refused at bind. A guest that had not bound
yet can bind after a restart and run the whole query.

The proof turns the policy off because Cloudflare documents a different
behavior: an instance returns to the stopped state when its process exits, and a
Durable Object must start it again after an out-of-memory stop. With the policy
on, the proof would test Docker's restarts and not our stop protocol. The check
that no stop is confirmed while the guest is live is unchanged.

`local_workerd_restarts_failed_guest` keeps workerd's policy. It passes only
when Docker starts the failed guest again and the Runner asks to confirm its
stop while Docker still shows it running or restarting. The order it checks is
exit, then the Runner's report of that exit, then the confirmation request.
Whether the second start lands before or after the request varies. If it fails,
a workerd or Runner change may have altered this behavior, so review this
section and the policy change. It documents a local tool and proves nothing
about Cloudflare.

## Checklist for the first hosted trial

Use an isolated, capped trial with the exact release image. Go in this order.

1. **Run one guest that fails on purpose, and nothing else until its result is
   known.** Cloudflare does not state in general that nothing restarts a
   container after an error. Check that:
   - the container is not started again;
   - what the Runner sees: the value of `running` and the exit code from
     `monitor()`;
   - a guest that exits before bind does not come back and bind.
2. **Reconcile after every job from here on.** Compare Cloudflare's container
   IDs, boot IDs, exits and placement with our launch, monitor, destroy and slot
   records. Keep watching for delayed starts and strays.
3. **Prove the cost controls.** Test the run cap and the manual stop path, and
   list what the provider still has running.
4. **Check other endings:** a clean exit, an out-of-memory stop and a forced
   destroy.
5. **Check the network before any general query or private data.** The guest must
   not reach UDP, DNS, IPv6 or a public address. Test UDP first, because local
   workerd lets it out. If a hosted guest can send UDP, stop: that blocks the
   product until it is closed.
6. **Check the instance.** User, `MALLOC_ARENA_MAX`, half a CPU, 4 GiB, scratch
   type and free space on the 8 GB disk with the image installed.
7. **Run a small query** of about 30 slices. Measure cold start against the
   5-second bind and 30-second launch windows. Compare the bill with the price
   table.
8. **Check real R2.** Create-only and conditional writes and readback, with
   ambiguous, duplicate, conflicting and lost replies. Read results across
   faults. Confirm that debits precede charged operations.
9. **Check scans.** One scan that uses all 16 STOP reads, within the 32-call
   subrequest limit. STOP timeouts and late replies. Worker CPU time and the
   128 MB limit. Drop a connection mid-scan, then check slot release and the
   next query. Measure STOP to the scan's end and to the physical stop.
10. **Move the Runner.** Restart or move its Durable Object with a live guest, a
   frozen guest, and just after `start`. Look for a lost reply, a second copy or
   overlapping placement. Compare late alarms with the inactivity timeout, and
   the physical stop with new admissions. Confirm that the guest's own watchdog
   bounds a stray.
11. **Run large data that does not compress:** a 1 GiB projection, a sort, a
    join and a compaction. Record memory and disk.

## Type of VARCHAR casts

An ordinary `CAST(... AS VARCHAR)` publishes plain `Utf8`. Ballista's session
turns off `datafusion.sql_parser.map_string_types_to_utf8view`, which DataFusion
turns on by default, so the native check sets that one option to match. Schemas
and values are still compared exactly. `joined_image_map` and
`joined_image_nested` also read the key type from the published file and require
`Utf8`, because a shared setting alone could hide a later change.

## Proof boundaries

- Wrangler enables outbound interception with Internet disabled. A container on
  a normal bridge first reaches each witness on the runner: IPv4 TCP and UDP, a
  DNS question on port 53, and IPv6 TCP and UDP. The same probe then runs in the
  guest's container as the guest's user, and only the IPv4 UDP witness may hear
  from it. A TCP connection counts even without any data. **Local workerd does
  not block the guest's IPv4 UDP**, even with Internet disabled: its helper
  container sits on Docker's normal bridge and intercepts TCP. The case states
  this result exactly, so it fails if either side changes. Refusing UDP is still
  required: the first hosted trial must show it before any general query or
  private data runs there. TCP, DNS and IPv6 must be blocked here. IPv6 may fail
  there only because the guest has no IPv6 route. No outside host is contacted,
  so this says nothing about a public address or Cloudflare's network.
- The scan credential must not appear in the guest's Docker record, which holds
  its environment, arguments, mounts and labels, or in the running process's
  environment and arguments. The guest must have no arguments and no mounts.
  Guest memory and files inside the image are not searched.
- A bind checkpoint checks the live process and its Docker image layers. It
  applies and verifies the 4 GiB cgroup limit and a quota of half a CPU before
  letting bind proceed. The `measure` cases use different random data in every
  row, except `joined_image_gib`, whose 1 GiB holds two values, one of them
  almost everywhere. The random projection returns about 870 MB: at this row
  size a part holds 4,096 rows and a result holds 128 parts, so 1 GiB cannot
  fit. Each case records `memory.peak`, the cgroup's own high-water mark. It
  also samples `memory.stat` and scratch about four times a second and prints
  the largest sampled values. It observes the scratch filesystem, free space,
  ownership and mode. This cannot qualify the hosted 8 GB disk.
- Each case must reach its request checkpoint or debugger source line. The
  debugger attaches to release code built with line tables. It does not inject
  an environment override or change the executable. A missed point is a failure.
- Runner/authority and scan failures kill the corresponding workerd process.
  Wrangler restarts it under the same supervisor.
- `planning--contact` drops the Runner's Docker monitoring connection while the
  guest is frozen but alive. The Runner must destroy it before it confirms.
- There is no guest process to kill at the two pre-start checkpoints. Those
  rows run only with the Runner/authority and scan process victims.
- The authority must durably debit an authorized storage operation. Requests
  that are refused or lose contact before the debit are not authorized. The
  proof compares recorded debits with persisted per-job totals and limits.
- A guest killed before it sends publish (`publish-start--guest`) must leave the
  result invisible. Once the gate holds the request (`before-publish--guest`),
  the gate can still commit it, so the reader must see nothing or the exact
  result. A lost scan process after the last scan allows a valid publication.
- A list, a struct and a map must match native DataFusion. A dictionary result
  must be refused before any scan. A wide view result over the Flight limit must
  be refused with nothing published. The random-text sort stays under that limit
  to reach compaction. Any other result refusal, a schema mismatch or a host
  startup failure fails its case. `guest_result_split_unsupported` has no case
  here and is covered only by the guest's unit tests.
- The job uses emulated storage and Docker's local behavior. It cannot
  qualify managed-runtime placement, split-brain or restart-survival
  guarantees, late provider starts, real R2 conditional PUT behavior,
  provider subrequest limits, Worker CPU and memory limits, or billing.
