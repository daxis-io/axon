# Native COUNT reservation qualification

The hosted GitHub Actions job runs the actual `axon-orders-revenue --authorized-handoff` binary
and Workerd on the same runner, using numeric loopback. Build with the non-default
`count-admission-qualification` feature and explicitly set
`AXON_COUNT_QUALIFICATION_STORE_ENDPOINT` to the fixture's `http://127.0.0.1:<port>/v1/count-store`.
Without that opt-in the existing receiver path applies.

The receiver authorizes the request and applies its existing request and profile limits before
the Store binding probe. The reviewed #290 preflight checks the coordinator binding and reads the
owner's reservation head and the STOP record. A clear preflight permits one create request with the
same reservation key and receipt as the ordinary receiver. The bridge permits that key only and
runs #295's coordinator Store check, durable intent, conditional PUT and authority-owned readback.
Only a fresh settled create yields the Store's `created` reply. The receiver then returns HTTP 503
`qualification_admission_settled` before capture, marker writes or task dispatch. Refused and
ambiguous attempts exit through the same isolated branch. The branch does not construct the direct
S3 backend.

An elapsed deadline during binding or STOP preflight returns `deadline_exceeded`. Once the
receiver starts the create call, an elapsed deadline, lost response, or unusable response returns
`outcome_unknown`. A well-formed Store refusal carries a definitive no-write outcome. The receiver
sends each Store request once per invocation. Explicitly submitting the same execution again can
reach the Store. The authority tracks an identical receipt, or refuses a different receipt for
the same action and generation. Neither case dispatches another conditional PUT.

The hosted workflow builds the default binary from the exact checkout and runs both binaries
with only loopback networking. The scoped marker client input is described below. The default binary gets the same scoped endpoint setting and the same
direct S3 stub configuration. Its STOP read and conditional admission PUT exercise the S3 destination
that the scoped tests require to have zero arrivals. The absent capture directory then produces the
ordinary snapshot refusal.

The artifact records the checkout, actual PR base relationship, verified reviewed authority
ancestor, byte-verified #290 fixture commit and hash, both build invocations and executable hashes,
lockfile hashes, runtime versions, and per-case observations. The test covers 33,315 and 33,316
bytes, scope and wire refusals, same-ID replay, conditional collision, both local STOP checks, and
unusable acknowledgement. The held-dispatch case observes a pending authority operation and absent
R2 claim when the receiver times out, releases the held write, and verifies the late landed claim
and zero additional dispatches or PUTs on explicit replay.

The branch is based on main at merged #296, which includes #295.
The byte-for-byte `fixtures/count-scoped-preflight-38d1bc61.js` copy comes from #290 at
`38d1bc61fe2d29157341c344cb7467f9ac074e1c`. The test checks its SHA-256 and uses the same
manifest and scope as the native preflight test there. This fixture does not require merging #290.
If a shared native transport is adopted later, one review can depend explicitly on both reviewed
heads via a separate composition ref, or the native transport can land first and the dependent
patch can be rebased. Neither requires changing an existing review's branch for this gate.

This covers the receiver-to-authority component boundary with local R2 and SQLite. It does not
qualify COUNT output, live STOP ordering or any provider.

## Running-marker qualification

The same loopback receiver can opt into the marker sequence with
`AXON_COUNT_QUALIFICATION_MARKER_OWNER`, a 64-hex token pinned independently of the
enforcement-owner digest. The hosted cases derive the reproducible token from
`sha256("axon local COUNT marker owner v1")` and assert it against the workflow pin and receipt.
Each case uses isolated SQLite and R2 storage with one generation, including when Workerd
restarts. The sequence runs after the reservation and before capture. The receiver
calls Rust's `mark_running` and `unmark_running` with the same `CountStoreClient` transport it
uses for the STOP read. The dedicated Workerd binding pins the coordinator role, physical
CONTROL and OUTPUT scope, execution, enforcement owner and marker owner. The #247 Store
still refuses mutations. The qualification Durable Object handles only the exact marker and
owner slot effects and journals each dispatch in SQLite before calling local R2. Both the Rust
transport and Workerd limit coordinator marker calls to point operations on the exact bound
keys. Without the marker pin, all GET requests retain the original STOP-only preflight route and
its refusal wire format.

In the release case the Rust helper performs a create-only owner-slot PUT, a create-only
marker PUT, a marker DELETE, and an ETag-matched owner-slot CAS. The authority checks the
exact Rust marker bytes with #292 and retains the trusted bytes while the slot still holds the
owner. After an acknowledged delete and exact marker absence, the authority permits the CAS.
It settles #292 removal from that retained pin, observed absence and the released slot, then
permits lifecycle generation release. The pre-capture path has no execution writer, so it can
prove that execution never started. A started execution would need durable settlement with
completed fencing, as described by #241 and #243.

The restart case holds the real marker PUT acknowledgement before the authority can journal
it. It installs lifecycle STOP, lets the native request time out, and replaces Workerd while
the acknowledgement is held. The replacement retains the pending SQLite effect and active
generation alongside the actual R2 marker and owner bytes. Exact wire replay cannot dispatch
a second create. Cleanup and the slot CAS are refused while the create is pending. The native
receiver's retry sees STOP. This qualifies STOP installation and retention of ownership during
uncertainty. A recovery contract for that retained intent must establish that the exact earlier
write is settled, authorize cleanup for the stopped generation, and verify the released slot
and exact marker absence before clearing generation ownership. A separate collision case
leaves a foreign marker untouched and verifies the durable collision fence and retained owner.
Unresolved marker DELETE and owner-slot CAS acknowledgements can hold
ownership indefinitely. The fixture fails closed on these effects and
does not qualify their recovery.

The default executable, Clippy, handoff tests and serialization golden run on the pristine
branch head. Before #248 lands, only the scoped executable uses the exact `count_store.rs` blob from #248 at `baf8515476cfa2f648d6e06f3cca39b8e537cc50` as its
one source overlay. CI restores the checkout and verifies its client hash and clean Git status
before running Workerd. Merged #296 at `808d3543d1bb89a0563e6405ee42f74cede98e56` remains the
baseline for the original client overlay. CI checks the Rust marker helper against the
reviewed #241 merge at `082ea5c9f4aa4ddc56aa6a8b1bb19362fd2698b6` and the read-only Store fixtures against #247 at
`239e58338ad329acca2726089ce5b34cfba4a987`, including its #238 ancestry. The artifact records
the overlay hash, module and executable hashes, Workerd version, SQLite effect history and
R2 observations. The default and read-cap controls still run, along with zero arrivals at
the direct S3, table, leaf and reducer spies for the scoped cases.

### Merge readiness

Keep #298 on main as a draft until #248 is merged. The separate
`COUNT marker client on main (#248)` check verifies the GitHub merge state, the main base
ancestry, and the reviewed client hash on both the PR base and head. After #248 merges, update
#298 from main and require the joined qualification to pass with `scopedSource: "checkout"`
in its provenance. If #248 lands different client bytes, review and update the source pin
before marking #298 ready. An overlay run can validate the integration while #248 is open.

## Scoped capture and planning

The capture profile adds `AXON_COUNT_QUALIFICATION_CAPTURE=1` to the qualification-feature
receiver. The loopback Workerd profile must have a pin for the reservation digest, manifest
digest and absolute deadline. An opt-in without that pin fails at binding before admission
or marker creation. The stock binary ignores the opt-in. At 33,315 bytes the retained fixture
refuses before Store access, capture, external table calls or task dispatch. Its 33,316-byte
reservation sets aside 16,384 bytes for capture and planning and 16,932 for the leaf.

Once the admission and marker have settled, the SQLite authority binds the single capture
nonce to the exact reservation operation, marker-create operation, owner slot ETag, physical
scope, execution, epoch and generation. It reads back the marker and slot before the grant,
before bundle reads, at the boundary between capture and planning, and before closing.
Replacing the marker between those stages refuses planning and release. The planner runs on
the private frozen snapshot. A capture-only meter checks object size and range from metadata
and charges the original budget before issuing a body read. The focused Rust test instruments
the underlying store to verify that an over-cap request issues no body read. The Workerd
integration also exercises the planner with a lower budget and a projection rejected by Delta.

A definitive begin refusal writes a durable `refused` row and permits cleanup of that unstarted
capture. A receiver whose deadline elapses after a confirmed marker but before sending begin
can record the same refusal without opening the source. Following a lost begin reply, an
exact durable refusal is sufficient for cleanup. An absent or pending row retains the owner. An acknowledged
grant runs in a native actor that joins each capture and planning future, including blocking
work, before sending finish. A request timeout leaves that actor responsible for cleanup.
Source and planning reads use the original absolute deadline. Finish and release each have
two bounded attempts and can proceed after the deadline without reopening the source.
An exact finish replay recognizes the closed row. If both finish replies are lost, release
still requires that exact durable closed row. If neither finish reaches SQLite, the pending
row refuses release. A pending marker DELETE or CAS also refuses release instead of
redispatching. A process loss before a durable finish, a foreign marker or an unresolved
physical effect requires operator investigation. The harness has no recovery authority for
those cases.

Release verifies physical marker absence and the exact released slot before clearing the
generation. The scoped response is HTTP 503 `qualification_capture_settled` with snapshot and
plan metadata. It verifies placement of one leaf scan and a plan with one reducer task. It
does not run either task or produce a COUNT result. The authority journal records the
reservation PUT and marker effects. These writes do not represent task dispatch.

The STOP faults hold a begin or committed finish acknowledgement and restart Workerd on the
same SQLite and R2 storage. Lifecycle STOP, the grant and the held owner survive. Cleanup stays closed
and publication fencing and provider drain remain unacknowledged. Only the SQLite lifecycle
installs STOP in this profile. The physical CONTROL read can refuse an already-present STOP
object and provides no ordering guarantee for an out-of-band writer. The separate Rust cases
exercise the merged #241 execution-record and STOP fencing behavior on local commit stores.

### Fixture and source identity

The branch starts at merged #298, `c7bfb7776c9bc33719789c4df4d4b2addc3e4edc`, and
incorporates main at `22c7518750915cf907e9ceb2c01528927648c6c0`. It uses the merged #248 Rust
client bytes and the merged #241 settlement code from
`082ea5c9f4aa4ddc56aa6a8b1bb19362fd2698b6`. The same exact-head CI run exercises the
front door's STOP after sealing and retains the running marker until a stopped execution is
settled. Those Rust regressions use the existing local commit-store harness. The existing workflow pins the #290 preflight and read-only
#247 Store fixture, including its #238 ancestry. The earlier checkout-only marker receipt is
[run 50700009222](https://github.com/daxis-io/axon/actions/runs/50700009222) at
`5a5a6c384d9807982a5caa3a5a926b1bc16137c2`.

The capture test uses the v0 log, Parquet and reproduced v1 append from #233's retained
`integrated-count.JAqRa57a/count-7d321325` run at
`7b69dbb9d57ca5fdddbfea148a68e9dffc19abb4`. It pins the manifest
`1cb406ecc6ad702d4e95bcdc713c4b863dd3368ff54875caed45e7c699f2d646`,
the v1 log digest `78ce06f1405434cd892950baefa6c913123a8600863d94c5b7f8671c2dcd6ee0`
and the original synthetic table URI. The appended Parquet duplicates the original bytes.
The execution ID, receiver profile, deadline and exchange scope are isolated #298 test inputs.
Only the historical #233 run verified Arrow COUNT 10 at v0 and independently counted 20 at v1. Its Arrow has SHA-256
`82db6865204309f5e22c7c4881791e3e20b7675d72128a28b514ebf925637024`.
The scoped capture receipt contains no observed row count or Arrow output.

### Dispatch boundary

The [leaf COUNT handler](../../../../scan-leaf-worker/src/lib.rs#L643) creates its single-use
claim through its raw OUTPUT binding. The [native executor](../../../../native-executor/src/main.rs#L160)
builds its own control and exchange stores. The [front door](../../../src/server.rs#L668)
acquires another owner and starts the execution through its own store path. The
[coordinator](../../../../object-commit/src/coordinator.rs#L991) seals stages and publishes
through its commit store, and [STOP fencing](../../../../object-commit/src/ops.rs#L352) works
through the running marker and execution record. The merged qualification only orders
admission and marker effects. The pinned Store has no writes and deliberately refuses leaf
claim mutations. Routing these writers around it would give the scoped owner no authority
over claims, execution state, or late seal writes.

A joined execution needs one scoped writer contract covering the dispatch grant, leaf claim,
exchange, seal and execution-record operations, and a settlement path that orders cancellation
or completed fencing before owner release. #238 and #247 are open and the #247 fixture is
read-only. #241 now supplies completed-fence settlement on main. The scoped qualification
still needs writers and an authority observation that connects that settlement to its own
generation. #227 remains open for private hosted task transport. None of the open branches
is an implementation input to this slice.

### Scoped execution-record prerequisite

The feature build accepts `AXON_COUNT_QUALIFICATION_EXECUTION=1` with
capture and a matching local fixture pin. The regular reduce driver uses
the captured table. Both planning passes share the 16,384-byte meter.
The separate signed leaf allowance is 16,932 bytes. Both task clients
address dedicated refusal routes on the loopback Workerd fixture. Each
actual arrival is durably counted and the route rejects it without a
task binding. Scoped requests into the exchange namespace are counted
and rejected, and closure checks the dedicated output bucket is empty.

The fixture authority admits an execution-record create and two
ETag-matched cancellation CASes for a stage-free execution. The driver
submits its real partial stage create to the pinned coordinator Store,
which returns `durable_authority_required` on
`x/<id>/_control/<id>/partial/_stage.json`. The native client accepts
only the decoded rejection for that exact create. The authority then
requires one observed Store refusal, zero task and output arrivals and
the fully reconciled two-phase cancellation before release. The exported
journal omits the capture nonce.

The probe intentionally holds the marker and generation if it cannot
prove the expected refusal or if any task or output request arrives. It
also holds when the closure cannot be read back with its exact operation
provenance. Incomplete, prepared, or refused execution effects can keep
ownership held indefinitely. Abandon and expiry cannot bypass the hold.
A lost final-CAS
acknowledgement can settle after restart once the proven run's exact CAS
is observed. The opt-in is persisted with the local capture grant so a
restart without the flag cannot turn it into a capture-only release.
When Workerd reopens a pre-probe capture journal, a SQLite transaction adds
the grant mode with a capture-only default. The early execution schema
used the same journal table for capture-only and probe grants. Any grant
from that ambiguous schema is migrated as probe-held, including one with
an empty execution journal. The migration preserves the grant, markers,
and lifecycle STOP as stored.

One fault holds the final cancellation CAS before dispatch so local
lifecycle STOP can win. Another loses the CAS acknowledgement after the
write, holding ownership until a fresh Workerd instance verifies exactly
which operation landed. Joined COUNT execution remains open at the stage
and attempt grants, WASM claim and exchange writes, reducer, publication,
and independent seal and Arrow result verification.

## Scoped stage registration and leaf dispatch

The dispatch profile adds `AXON_COUNT_QUALIFICATION_EXECUTION=dispatch` to the native
qualification build and `COUNT_JOINED_DISPATCH=1` to its loopback Workerd fixture. The
profile retains #300's capture and planning grant. Its coordinator starts the execution,
creates the immutable partial and final plans, registers each in the execution record
with the observed ETag, creates both task fences, and advances the partial fence from
zero to one. The existing reducer driver requires both stage registrations before dispatch.

The authority checks the coordinator binding and authenticated loopback transport, ties
each journal entry to the capture nonce, marker and owner slot, and writes the intent
before submitting a conditional mutation. It checks the landed body, operation metadata
and ETag before acknowledging the write. The dispatch grant binds the exact signed task
digest to the partial fence's operation. The named CountDispatch binding supplies the
16,932-byte invocation allocation to the named CountLeaf wrapper, which runs the normal
WASM build. The wrapper's only writable binding delegates the per-execution allocation
claim to the same authority. The plan sets independent ceilings of 65,536 bytes for
aggregate-state exchange and 4,096 bytes for final output.

The next write requires a scoped create contract for the partial attempt's first
aggregate-state part. The authority journals the refused key, byte count and digest
without writing it. No reducer, seal or Arrow result can follow this refusal. The receiver
returns `outcome_unknown` and the authority retains the running marker and generation.
Replaying the signed leaf task after restart cannot consume the grant again.

The stage interleave installs lifecycle STOP while the immutable partial-stage create
is prepared and confirms zero bucket submissions for that create. The attempt interleave
installs STOP after the fence CAS lands but before its acknowledgement. Both restart
Workerd and verify the same journal and owner, zero leaf or reducer dispatches and an
unfenced publication state. These are lifecycle observations. A physical STOP writer
and its acknowledgement require a separate provider contract.

The `joined` GitHub Actions job builds the native receiver and the normal leaf JS/WASM
from the exact PR head. It runs the focused suite in a loopback-only network namespace.
Its receipt includes the parent source and proof identifiers, child blob IDs, binaries
and package hashes, per-case SQLite/R2 state, and the actual WASM body and metrics.

The fixture secret travels only over the numeric loopback endpoint accepted by Rust's
`LoopbackEndpoint::parse`. The scoped client disables proxies and redirects. The relay
also pins its numeric loopback upstream and rejects redirects before forwarding the
secret. The enforcement-owner digest selects the reservation, while the marker owner
pins the exact running marker and owner slot. Dispatch rechecks the reservation's
operation metadata and exact receipt digest and matches the leaf sink to the stage
plan under the settled execution digest and task fence.

The invocation's TABLES binding supports only two exact one-shot GETs. It reserves
the requested range before R2, meters the underlying stream once and passes only its
bounded body to WASM. The trace records requested and returned lengths independently.
The normal WASM build uses the named `STOP_STATUS` service for lifecycle and physical
record reads. This local service supplies observations and cannot write a provider STOP.

The leaf's HTTP 200 carries a versioned task result with an `Err` at the refused
aggregate-state part. It conveys neither an accepted receipt nor a query result. The
qualification holds a real claim intent, submits a concurrent copy of the signed
request and checks zero extra bucket attempts and table reads. Abandon can only create
a refusal before begin or replay that exact refusal. The joined tests exercise abandon
while the claim is pending, after dispatch and around the unacknowledged attempt write,
including across restarts with the joined mode disabled.

### Joined STOP settlement

The local fixture can opt in with `COUNT_JOINED_STOP_SETTLEMENT=1` in joined exchange mode.
It recovers a lost Store acknowledgement for the first native Parquet part. Workerd binds the
installed lifecycle STOP to the persisted scope and owner, waits for a terminal v3 response for
the admitted native task, and verifies the part by body, ETag and operation metadata. Missing
or substituted parts and a native transport failure leave the capture held.

The STOP settlement route accepts the epoch and STOP request ID. It uses the v3 cancellation
decision CAS, final task fence, stage tombstone and terminal execution CAS from the #241
protocol, preserving the already sealed partial stage. It rereads the exact records before
acknowledging that #243 STOP identity. The deadline path remains separate. A local drain receipt
does not claim provider drain, and a lifecycle STOP does not write a CONTROL STOP object.

The owner marker and generation remain held after local acknowledgement. Under STOP, new
marker removal cannot register and resume cannot clear STOP with an active generation. The
qualification exercises the release refusal and leaves those guards in place.

Closure writes use the verified nonmutating Store binding and dispatch directly through the
durable journal. The loopback regression boots a Store capable of applying the matching
conditional write and traces its RPCs as well as actual R2 calls before side effects. It
also changes only the ETag in a controlled read view, preserving the stored body and operation
metadata. A missing R2 response leaves the expected ETag unset and the grant held. An R2 reply
whose ETag was persisted before the caller acknowledgement was lost can be reconciled.

A terminal record may already contain `Cancelled.fenced=true` while the settlement API still
returns `unknown`. Readback completes the local STOP acknowledgement. The real lifecycle
resume method refuses that acknowledged STOP while the original generation is active.

The acknowledgement has its own provenance, separate from `lifecycle.fenced`. In the same
transaction that sets the fence, the settlement mints one `stop_ack` row. Its identity is the scope
and owner, the STOP installation (epoch, request ID, install sequence), the active generation, the
exact admitted native task, and a SHA-256 of the verified part and terminal fence rows. `stopAck()`
reports trust only for that identity, while the STOP is installed, publication is fenced and the
generation is held. A refused resume can set the fence flag from caller-observed evidence, but it
never mints a proof. An object created before the table has no row and fails closed. Replaying the
same identity writes nothing. A different identity for the same installation and generation is
refused.

Each proof also stores a witness: the exact 20-row execution journal the fence was verified and hashed
from. The acknowledgement is trusted only while the live owner, the admitted native task and that journal
still equal the stored values. `stopAck()` recomputes them and never writes. A drift in any of them,
a generic lifecycle with no joined witness, or a row that changed after the ack is untrusted. The
settlement's final transaction recompares the live journal with the witness, not only the digest.

Replay is decided before any binding RPC, verification or write. An exact stored proof answers
read-only, with no SQLite mutation, no sync and no bucket call. Drift is refused as `stop_ack_drift`
with no write. For each drift the qualification proves three separate states: the injected snapshot differs
only in the drifted field, the refused settle leaves that snapshot unchanged, and the restore returns the
exact original, which then replays. It counts mutations and syncs and checks the bucket trace around each
settle. `test/count-stop-ack-adapter.test.mjs` runs the same checks on the real adapter with a seeded STOP;
only the native run shows that a joined STOP settles. Release and resume are unchanged and remain blocked while the generation is held.


### Local STOP release and resume

The joined native gate in `.github/workflows/count-stop-release-resume.yml` uses the admitted receiver's own boot, matching reducer terminal and Store journal. The marker and held owner slot carry the R2 versions returned by their original create acknowledgements. A same-byte replacement has a different version even when its ETag is unchanged. The STOP release checks the exact versions, bytes and ETags. It clears the held generation only after atomically committing the receipt with STOP still installed.

The local Workerd graph has one authority-controlled writer for the owner slot, marker and physical STOP keys. The read-only coordinator Store cannot write those keys. The fault harness writes replacements and physical STOP through the same Durable Object lock as cleanup. It installs physical STOP under that lock, and resume takes the lock after verification but before observing physical STOP and committing. The successor's create-only reservation runs inside the same boundary. Fixture replacement is available only in deliberately isolated negative runs. The authority refuses release without the local writer capability.

R2 DELETE has no conditional version argument here, and the slot CAS conditions on ETag. An independent CONTROL writer could still replace an object between the last version read and the mutation. Qualification relies on the isolated local graph for exclusion. A same-guest or provider gate must establish the corresponding real writer exclusion or stronger storage primitive before enabling release.

A DELETE or CAS lacking a durable acknowledgement leaves the generation held indefinitely. Absence alone cannot identify a DELETE, and a landed CAS without its acknowledged version cannot be attributed safely. Exact committed receipt replay requires no bucket calls or writes. There is no redispatch or recovery path for those unproven writes. Resume requires separate verified authorization and preserves any physical STOP.
