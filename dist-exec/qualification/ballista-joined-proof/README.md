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
cases has passed. A failed case is cleaned up so that the later ones still run.
Failures print a timeline that puts the Runner's own view of its container
beside Docker's events.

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

`local_workerd_restarts_failed_guest` keeps workerd's policy. It passes only when
Docker starts the failed guest again and the Runner confirms its stop while
Docker has it live. If it fails, a workerd or Runner change may have altered this
behavior, so review this section and the policy change. It documents a local tool
and proves nothing about Cloudflare.

## What the first hosted trial must check

Cloudflare does not state in general that nothing restarts a container after an
error. The first hosted trial must check:

- A container that exits with an error is not started again.
- What the Runner sees at that moment: the value of `running` and the exit code
  from `monitor()`.
- A guest that exits before bind does not come back and bind.

## Known failure: list and map functions

`joined_image_list`, `joined_image_map` and `joined_image_nested` end with
`guest_query_failed`, while native DataFusion accepts the same SQL.
`Executor::new_basic` in the guest's `host.rs` uses Ballista's default function
registry, which omits DataFusion's nested functions such as `make_array` and
`map`. `joined_image_struct` passes because `named_struct` is a core function.

## Proof boundaries

- Wrangler enables outbound interception with Internet disabled. A direct
  bridge container proves the local witness is reachable, then the same probe
  inside the guest container runs with the guest's user and must fail.
- A bind checkpoint checks the live process, its environment and its Docker
  image layers. It applies and verifies the 4 GiB cgroup limit and a quota of
  half a CPU before letting bind proceed. It observes the scratch filesystem,
  free space, ownership and mode. This cannot qualify the hosted 8 GB disk.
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
- The scan Worker stops a scan when it cannot read STOP within one second. The
  proof times each read and reports it after the reply, outside that second.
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
