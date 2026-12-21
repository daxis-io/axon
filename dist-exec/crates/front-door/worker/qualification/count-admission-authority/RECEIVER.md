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
Lost DELETE and CAS acknowledgements are outside the tested fault coverage.

The default executable, Clippy, handoff tests and serialization golden run on the pristine
branch head. Before #248 lands, only the scoped executable uses the exact `count_store.rs` blob from #248 at `baf8515476cfa2f648d6e06f3cca39b8e537cc50` as its
one source overlay. CI restores the checkout and verifies its client hash and clean Git status
before running Workerd. CI checks the stock client before overlay and the Rust marker helper
against merged #296
at `808d3543d1bb89a0563e6405ee42f74cede98e56` and the read-only Store fixtures against #247 at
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
receiver and requires the numeric loopback Store endpoint and marker owner. The Workerd case
pins one reservation digest, manifest digest and absolute deadline. The native receiver validates
the bearer, execution, owner, resource, policy, query, snapshot and cap before admission. At
33,315 bytes the test uses an absent source and asserts no Store arrival or write, external table
call, S3 fallback or task dispatch. At 33,316 bytes the existing reservation spends 16,384 on
bounded capture and planning and sets aside 16,932 for the planned leaf.

The SQLite object records one capture grant only after it has observed the exact admission
receipt and running marker. The native receiver opens the approved bundle only after the grant
acknowledgement. It runs the existing Delta freeze and aggregate planner against bounded
memory, checks that the v0 plan places one scan on the leaf and one reducer on native, then
closes the grant with the same request nonce. The authority verifies marker absence and the
released owner slot before releasing the generation. The response is HTTP 503
`qualification_capture_settled` with captured snapshot and plan metadata. A same-size modified
Parquet file fails the manifest check and returns `snapshot_mismatch` after verified cleanup.

The fault case holds the grant reply after SQLite sync, installs lifecycle STOP while the
receiver is waiting, lets the deadline expire, then restarts Workerd on the same SQLite and
R2 storage. A second grant, a foreign close, marker cleanup and generation release cannot
advance the pending capture. The receipt records STOP installation, the pending grant and
the held owner. Publication fencing and drain remain unacknowledged. The capture profile
has no task or result writer. The admission receipt is the sole allowed publication intent.
An unresolved grant deliberately retains ownership. Only the SQLite lifecycle installs STOP
in this profile. The receiver has no route that writes the physical STOP object. Its inherited
CONTROL read can refuse an already-present object, and supplies no ordering guarantee for an
out-of-band writer.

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
The earlier run's independently verified Arrow (10 rows counted at v0, 20 at v1) has SHA-256
`82db6865204309f5e22c7c4881791e3e20b7675d72128a28b514ebf925637024`.
That Arrow receipt predates the scoped authority composition.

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
