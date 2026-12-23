# COUNT CONTROL authority (create-only slice)

One private Durable Object that serializes durable STOP and one create-only admission (owner slot, then
running marker), and is the only bound writer of a dedicated `CONTROL` bucket. **Not deployed, closed as
committed, no consumer wired.** `wrangler.count-control.toml` holds placeholders and both flags are `"0"`.

| File | Role |
| --- | --- |
| `src/count-control-authority.js` | The Durable Object: STOP, admission, R2 effect journal, readback |
| `src/count-control-entry.js` | `CountControlOperator`, `CountControlCoordinator`, `CountControlStop`; the default handler is 404 |
| `wrangler.count-control.toml` | Placeholder bucket, class binding and pins |
| `harness.mjs`, `caller.mjs` (here) | Test-only entry with fault injection, and a caller that holds only Service bindings |

```sh
npm ci --prefix dist-exec/crates/scan-leaf-worker
cd dist-exec/crates/front-door/worker
node --test test/count-control-authority.test.mjs
```

Set `AXON_COUNT_RUNTIME_PACKAGE` to another `package.json` to use an existing compatible install
(`wrangler 4.169.1`, `miniflare 5.20261127.1-beta`). CI runs the file through `node --test`.

## Contract

- **One order.** `CountLifecycle` (unchanged) and the effect journal share one SQLite database. STOP and
  the intent of its record commit in one transaction. Generation, lifecycle operation, admission and slot
  intent commit in another. The lifecycle is held as a private field, so none of its RPCs are reachable.
- **One dispatch.** Each object has one durable intent and random attempt ID. After `storage.sync()`, STOP
  and the intent are read in the same turn as the conditional PUT. An intent is never sent twice.
- **Exact completion.** A write settles only when a readback matches its bytes, attempt ID and, when it was
  acknowledged, its version and ETag. The lifecycle then re-reads both objects before the grant.
- **STOP first.** STOP commits with any work pending and is in force from that commit. No slot or marker PUT
  starts afterwards. Its record may stay held; reads and admission use SQLite and do not wait for it.
- **Held means held.** A 404, a lost acknowledgement, a collision, a mismatch or a restart holds the write.
  `status` re-reads held writes, and an exact match records what is stored. It never grants: only an
  admission that ran uninterrupted, with every write acknowledged and read back, is granted, and only once.
- **Refusals write nothing.** A refused STOP or admission rolls back its whole transaction, including the
  scope that `CountLifecycle` binds before it checks an epoch.
- **Pins.** The scope is at most 1024 characters, as in the lifecycle. Separately, the marker's full URL
  (`<scope>_ops/running/<execution>~<owner>`) is at most 1024, the lifecycle's key limit. Either excess closes
  every entrypoint.
- **Create-only.** `remove`, `compareAndSwap`, `clearStop`, `release` and `resume` return `create_only`
  before the Durable Object or bucket is reached.
- **STOP reads.** The `stopStatus` contract of `src/lib.js`.
  - 423 when SQLite or R2 holds a STOP, even if the stored scope is missing or foreign.
  - 204 only when the pins are valid, admission is enabled, SQLite is clear and bound to exactly this scope,
    and R2 confirms the record is absent.
  - 503 otherwise. That includes a fresh authority: its scope is unbound until the first admission or STOP
    commits, and a read never binds it. Callers must not expect 204 before the admission.

Only a reply with `admitted: true` is a new grant. A `tracked` reply always has `admitted: false`; its
`granted` field reports history and authorizes nothing.

Once the admission row is durable, a lost acknowledgement or a restart ends the pilot's one admission. That is
deliberate: recovering it needs the release slice. A refusal or a restart before that row commits consumes
nothing, and the same request can still be admitted.

## What the evidence covers

Tests build every Worker from the checked-in config through Wrangler and replace only its vars. Topology tests
run the production modules. Fault tests subclass the production class and wrap only its bucket binding and
`storage.sync()`. Mutation tests remove one guard from the source and show that its scenario then fails.

It is local workerd, SQLite and R2 simulation. It does **not** show anything about Cloudflare credentials,
tokens, deploy rights, real R2 or real Durable Object replacement. Known limits:

- An account administrator, an R2 token or another deployment can add a writer. Code cannot prevent that. A
  writer that copies the bytes *and* the attempt ID after a lost acknowledgement would not be detected.
- The R2 Workers API reference does not document `"*"` for `etagDoesNotMatch`. The local runtime and existing
  Axon code rely on it; real R2 must confirm it before deployment.
- Cloudflare documents that a replaced Durable Object can run until it next touches storage. A PUT it already
  sent can land late. It stays held, and cannot grant.

## Deferred, each a separate review

1. **Release and clear.** No delete is defined here. An unacknowledged delete could later remove a newer
   object, so release needs its own held state.
2. **Exact physical STOP identity.** Which STOP version release must verify, and when the record is cleared.
   Merged qualification code expects the record to be absent at release; that conflict is unresolved. A held
   STOP record is also never re-sent in this slice.
3. **Same-launch Cloudflare drain.** Proof that the exact admitted container launch ended, and that its OUTPUT
   writes drained.
4. **Consumers and deployment.** Routing the reservation, dispatch and leaf STOP reads here; a dedicated bucket
   with no expiry rule; restricted deploy and R2 rights with a verified inventory; STOP installed and verified
   before any consumer is connected.
