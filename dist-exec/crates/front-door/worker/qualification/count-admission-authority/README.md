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
node --test test/count-admission-authority.test.mjs   # this qualification: 15 tests
node --test                                           # the whole worker suite, as CI runs it
```

Point `AXON_COUNT_RUNTIME_PACKAGE` at another `package.json` to use a different pinned tools package.

## What is pinned

| Input | Source | SHA-256 |
| --- | --- | --- |
| `fixtures/count-store-239e5833/count-store.js` | `239e58338ad329acca2726089ce5b34cfba4a987` (verified #247 head) | `eafd389f1cda5321d72859fe46ab8b481bced70e8551490bfca08d3594250e2f` |
| `fixtures/count-store-239e5833/lib.js` | same commit | `f4ab2e819336aaf8b00e677fce6e9a0695b327b7147d3217bb0be5f5d97d8928` |
| `fixtures/count-store-239e5833/count-store-entry.js` | same commit | `85d63ac14a417db5f4639e575892756660f55956341947a8560b27302fb5b688` |
| `src/count-lifecycle.js` (merged #249) | `main` at `3800fbfb22e270e158631bbb0283ad51f6e9fd28` | `88b2572e4ccdf1b30e7e21ee045065967e340ceaf0bb0900708c90ab11f4201b` |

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
4. **One create-only PUT:** `put(<root><key>, bytes, { onlyIf: { etagDoesNotMatch: "*" } })`.
5. **Settlement from the authority's own readback.** `AdmissionLifecycle.settleOperation` (`harness.mjs`)
   reads the persisted row, observes `<root><key>` itself, and passes that observation to the base
   class. A caller cannot supply evidence. The verifier settles only on a present object whose key,
   SHA-256 and length equal the persisted identity. Absence blocks (`absent`). A foreign object blocks
   (`ambiguous`). Evidence for another operation is refused.

Lifecycle identity: `execution_id` is the 64-hex digest of `count-store-execution-v1\n` plus the Store id
`q-1`, persisted in every row. `operation_id` is the SHA-256 of the owner, execution, physical key,
payload digest and length, so the same request has the same identity and a different payload is a
different one. The physical scope pin (`COUNT_LIFECYCLE_SCOPE`) must equal the Durable Object's name.

## Acceptance mapping

| Acceptance item | Test (`test/count-admission-authority.test.mjs`) |
| --- | --- |
| Real local workerd, durable SQLite, R2 | every test (Miniflare, `useSQLite`, `r2Buckets`); restart tests use the same persist directory |
| Durable intent before dispatch; one authorized create; exact readback | "one authorized create..." |
| Strict coordinator binding (owner, root, execution, key, payload) | "role refusals..." (pinned binding), "scope, role and action checks..." |
| Zero extra writes on replay | "replay of a settled admission...", "a create pending across STOP...", "a PUT whose outcome is unknown..." |
| Zero writes on mismatched scope, invalid action, stale identity | "scope, role and action checks...", "stale and conflicting identities..." |
| STOP installed before admission: zero writes | "STOP installed before admission..." |
| Pending/ambiguous create across STOP and restart: readback before settlement, no second dispatch, no resume while ambiguous | "a create pending across STOP...", "a late landing settles...", "a PUT that landed with its response lost...", "a foreign receipt..." |
| Unwired default and both role refusals fail closed | "unwired default...", "role refusals..." |
| Pinned #247 entrypoints over Service bindings | "the pinned #247 entrypoints, Service-bound..." |
| Authority observes readback; caller evidence ignored | "settlement is observed by the authority..." |
| Pins verified | "the pinned Store and the merged lifecycle are the exact reviewed bytes" |

The gate's two key controls were mutation-checked: disabling the exact-key check fails the scope test,
and making an absent observation settle fails the STOP/restart test. Both were restored byte-identical.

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
- **Mappings and constants that production would replace:** the execution digest mapping, the test
  owner digest (`COUNT_STORE_OWNER_SHA256`), and the publish-action reuse for receipts.
- **Unchanged in production.** `src/count-store.js` still refuses all mutations, the production Store
  entry has no lifecycle binding, and `src/` has no diff from `main`. This PR adds qualification only.

## Next seam (not in this PR)

1. Stacked on #247 (the Store source), a production change that lets the Store's own coordinator
   `create` reach this authority for the reservation shape, and wires the Durable Object binding.
2. The Rust coordinator's `reserve()` (`crates/orders-revenue/src/handoff.rs`) writes through its own
   object store with `put_if_absent`. It needs routing through the Store so that its create is the one
   admitted here.
3. #290's preflight (`src/count-scoped-preflight.js`) exercises binding, a reservation `head` and the
   STOP `get`. Extending it to the admitted create is the end-to-end seam. The owner marker, leaf and
   reducer writes stay out of scope.
