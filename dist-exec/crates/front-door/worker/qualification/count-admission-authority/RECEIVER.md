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
