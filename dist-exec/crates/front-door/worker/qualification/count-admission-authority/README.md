# COUNT admission authority qualification (one scoped reservation)

Local, test-only qualification of one real scoped-Store admission claim: the coordinator's
create-only `_ops/count-admission-v1/<owner>/<execution>` reservation receipt, admitted under the
merged `CountLifecycle` authority. It runs under the pinned Miniflare/workerd with a SQLite Durable
Object and local R2 (`CONTROL`, `OUTPUT`). Nothing here is deployed or bound: `src/` is unchanged,
no wrangler config references this directory, and the Store still refuses every mutation in
production (`durable_authority_required`).

Run it with `npm ci` in `dist-exec/crates/scan-leaf-worker` first, then:

```sh
cd dist-exec/crates/front-door/worker
node --test test/count-admission-authority.test.mjs   # this qualification: 19 tests
node --test                                           # the whole worker suite, as CI runs it
```

Point `AXON_COUNT_RUNTIME_PACKAGE` at another `package.json` to use a different pinned tools package.

## What is pinned

| Input | Source | SHA-256 |
| --- | --- | --- |
| `fixtures/count-store-239e5833/count-store.js` | `239e58338ad329acca2726089ce5b34cfba4a987` (verified #247 head) | `eafd389f1cda5321d72859fe46ab8b481bced70e8551490bfca08d3594250e2f` |
| `fixtures/count-store-239e5833/lib.js` | same commit | `f4ab2e819336aaf8b00e677fce6e9a0695b327b7147d3217bb0be5f5d97d8928` |
| `fixtures/count-store-239e5833/count-store-entry.js` | same commit | `85d63ac14a417db5f4639e575892756660f55956341947a8560b27302fb5b688` |
| `src/count-lifecycle.js` (merged #249, amended for STOP acknowledgement provenance) | `main` at `3800fbfb22e270e158631bbb0283ad51f6e9fd28`, amended on this branch | `c4424cba578e703ac258b737d965787fdfcc49d372153fc50e74fede91b290f1` (merged main lifecycle was `88b2572e4ccdf1b30e7e21ee045065967e340ceaf0bb0900708c90ab11f4201b`) |

The three Store digests are the ones `test/count-store-pair.test.mjs` pins for the verified #247
source. That file is on the #290 stack, not `main`; the admission test asserts the same digests locally. The fixtures are byte copies, not edits. Miniflare is the
`scan-leaf-worker` lockfile pin (`miniflare 5.20261127.1-beta`, `workerd 1.20261127.1`).

## How the claim is composed

`gate.js` (`admit`) is the only writer, and it writes exactly one object:

1. **Scope and role, from the pinned Store.** `makeCountStore(env, "coordinator").create({key, body})`
   runs the Store's own checks (root, pinned execution and owner, key shape, role policy, body).
   Its create always returns `durable_authority_required` after those checks and before any bucket
   access, so that verdict is the only one that lets the gate continue. Any other verdict refuses with
   zero writes.
2. **This gate's one shape.** The key must equal `_ops/count-admission-v1/<owner>/<execution>` exactly.
   The Store allows other coordinator creates (owner slot, marker, exchange); the gate refuses them as
   `not_the_reservation`.
3. **Durable intent before dispatch.** `CountLifecycle.registerOperation` inserts a `pending` row with
   action `publish` (the lifecycle's existing create-only action, so the merged authority is not
   changed). Only a `disposition: "dispatch"` grant allows the PUT. A replay returns `tracked`.
4. **Boundary guard.** Immediately before the PUT, the gate reads the durable row (`durableIdentity`)
   and permits the PUT only if it is `pending`, unfenced, and carries exactly this operation's identity
   in this epoch and generation. The snapshot is returned as `boundary`.
5. **One conditional create-only PUT:** `put(<root><key>, bytes, { onlyIf: { etagDoesNotMatch: "*" },
   customMetadata: { operation: <operation_id> } })`. The provenance is written atomically with the object.
6. **A null from R2 is a definitive collision.** R2 refused the create-only PUT, so the key already held an
   object, identical or not. The gate calls `recordCollision`, which first writes a fence row and then
   blocks the operation through the base class (reason `ambiguous`). Settlement checks the fence before
   it reads the bucket, so a recorded collision refuses (`collision_fail_closed`) at every later point.
7. **Settlement from the authority's own readback.** `AdmissionLifecycle.settleOperation` (`harness.mjs`)
   reads the persisted row, observes `<root><key>` itself (bytes, SHA-256, and the provenance metadata),
   and passes that observation to the base class. A caller cannot supply evidence. The verifier settles
   only on a present object whose key, SHA-256, length and provenance equal the persisted identity.
   **Same bytes without this operation's provenance are not settled.** Absence blocks (`absent`). A
   foreign object blocks (`ambiguous`). Evidence for another operation is refused.

Fault injection is labelled by where it acts. `crash-before-put` and `pre-bucket-throw` act before any
bucket call. `crash-after-collision-observed` acts after R2's refusal, before recording.
`lose-response-after-put` is a real conditional PUT that lands, followed by an injected loss of its
response.

Lifecycle identity: `execution_id` is the 64-hex digest of `count-store-execution-v1\n` plus the Store id
`q-1`, persisted in every row. `operation_id` is the SHA-256 of the owner, execution, physical key,
payload digest and length, so the same request has the same identity and a different payload is a
different one. The physical scope pin (`COUNT_LIFECYCLE_SCOPE`) must equal the Durable Object's name.

## Acceptance mapping

| Acceptance item | Test (`test/count-admission-authority.test.mjs`) |
| --- | --- |
| Real local workerd, durable SQLite, R2 | every test (Miniflare, `useSQLite`, `r2Buckets`); restart tests use the same persist directory |
| Durable intent before dispatch; one authorized create; exact readback and provenance | "one authorized create..." |
| The admission's own conditional PUT, observed at the bucket boundary; a preseeded different receipt is never overwritten (regression: fails if `onlyIf` is removed from `admit`) | "the admission's own conditional PUT is the write..." |
| Real collision carried through STOP and restart: persisted block, zero redispatch, no release or resume, exact foreign bytes | "a real conditional collision persists through STOP..." |
| Pre-existing byte-identical receipt is a collision, not the authorized write; a recorded collision never settles | "a pre-existing byte-identical receipt..." |
| Crash between collision observation and recording: identical foreign bytes cannot settle without provenance | "a crash between collision observation and recording..." |
| Real PUT whose response is lost (post-bucket injection) settles from exact readback with provenance | "a real PUT whose response is lost..." |
| Pre-bucket transport fault: no bucket call, operation stays pending | "a pre-bucket transport fault..." |
| Strict coordinator binding (owner, root, execution, key, payload) | "role refusals..." (pinned binding), "scope, role and action checks..." |
| Zero extra writes on replay | "replay of a settled admission...", "a create pending across STOP...", "a pre-bucket transport fault..." |
| Zero writes on mismatched scope, invalid action, stale identity | "scope, role and action checks...", "stale and conflicting identities..." |
| STOP installed before admission: zero writes | "STOP installed before admission..." |
| Pending/ambiguous create across STOP and restart: readback before settlement, no second dispatch, no resume while ambiguous | "a create pending across STOP...", "a late landing settles...", "a real PUT whose response is lost...", "a foreign receipt..." |
| Unwired default and both role refusals fail closed | "unwired default...", "role refusals..." |
| Pinned #247 entrypoints over Service bindings | "the pinned #247 entrypoints, Service-bound..." |
| Authority observes readback; caller evidence ignored | "settlement is observed by the authority..." |
| Pins verified | "the pinned Store and the merged lifecycle are the exact reviewed bytes" |

Five controls were mutation-checked, each restored byte-identical afterwards:

| Mutation | Test that fails |
| --- | --- |
| Remove `onlyIf` from the `admit` PUT | "the admission's own conditional PUT is the write..." |
| Remove the provenance check (`ours = true`) | "a crash between collision observation and recording..." |
| Remove the collision fence from `settleOperation` | "a real conditional collision persists..." and "a pre-existing byte-identical receipt..." |
| Disable the exact-key check in the gate | "scope, role and action checks..." |
| Make an absent observation settle | "a create pending across STOP..." |

## Limits (what this does not prove)

- **The local STOP is the Durable Object's `stopped` flag, and only that.** It refuses new
  registrations in the one object named by the pin. It does not fence a PUT already dispatched. It does
  not read or write the R2 `_ops/stop.json` record, so it is not ordered against that record (the
  Store's requirement (a) remains open). Another writer with the bucket credentials is not stopped.
- **Late writes are not fenced.** A PUT dispatched before STOP can land after an absence observation,
  and after a resume if nothing blocks it. The test simulates a late landing with an out-of-band
  create-only PUT. Absence blocks settlement; it does not prove no write will land.
- **Resume is test-only.** The resume verifier takes `fence`/`drain` booleans from the caller. Nothing
  here observes publication fencing or provider drain, so resume is not evidence of either.
- **Restart is a Miniflare dispose and reboot on the same persist directory.** It is not a `kill -9` of
  workerd, and the transaction boundary does not cover R2. Recovery depends on the durable pending row
  and a readback taken after the restart.
- **R2 is Miniflare's local simulator, not the Cloudflare R2 service.** The `etagDoesNotMatch: "*"`
  create-only refusal is verified only in the simulator (replay test).
- **One ordering domain, by convention.** The lifecycle's single-object ordering holds only while
  exactly one Durable Object is named by the pin. The pin closes other names but does not prevent a
  second deployment from using the same pin.
- **Provenance is the object's custom metadata, under the single-owner fixture contract.** It binds
  the bytes to one operation only while no other writer uses this owner's operation id in its metadata.
  A writer outside this contract that copies the metadata and bytes is indistinguishable here. The
  trusted-owner assumption is the one reconciliation relies on, so the contract is stated, not proven.
- **Collision claims can only block.** `recordCollision` is an RPC on the Durable Object, and whatever
  calls it asserts the collision. It can fence an operation; it cannot settle one. The fence is written
  before the block, so a crash between them leaves the operation blocked by provenance, never settled.
- **A real R2 exception after a landed PUT is not separately simulated.** The gate treats any thrown
  PUT as `unknown` and pending, like a lost acknowledgement. Only the post-bucket lost-response injection
  and the synthetic pre-bucket throw are exercised; the pre-bucket one makes no R2 call.
- **Mappings and constants that production would replace:** the execution digest mapping, the test
  owner digest (`COUNT_STORE_OWNER_SHA256`), and the publish-action reuse for receipts.
- **Unchanged in production.** `src/count-store.js` still refuses all mutations, and the production Store
  entry has no lifecycle binding. The only `src/` change is the lifecycle's STOP-acknowledgement proof
  (`stop_ack` table, symbol-keyed mint, read-only `stopAck()`), which no deployed config binds. The
  qualification adapter's settlement mints that proof; the proof gates nothing in production.
- **STOP acknowledgement proof (#307 adapter).** The joined settlement records the proof only when the
  fence, capture closure and proof commit in one transaction. Its identity is exact (see RECEIVER.md).
  The offline suite proves the authority rules (`test/count-stop-ack.test.mjs`). A joined native run is
  required for the real acknowledgement path, which needs the native binaries
  (`count-receiver-admission.test.mjs`).

## Next seam (not in this PR)

1. Stacked on #247 (the Store source), a production change that lets the Store's own coordinator
   `create` reach this authority for the reservation shape, and wires the Durable Object binding.
2. The Rust coordinator's `reserve()` (`crates/orders-revenue/src/handoff.rs`) writes through its own
   object store with `put_if_absent`. It needs routing through the Store so that its create is the one
   admitted here.
3. #290's preflight (`src/count-scoped-preflight.js`) exercises binding, a reservation `head` and the
   STOP `get`. Extending it to the admitted create is the end-to-end seam. The owner marker, leaf and
   reducer writes stay out of scope.
