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

The hosted workflow builds the scoped and default binaries from the exact checkout and runs both
with only loopback networking. The default binary gets the same scoped endpoint setting and the same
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

The branch is stacked directly on #295 at `4bb323a1dbe37656b664461f635598468c3932d7`.
The byte-for-byte `fixtures/count-scoped-preflight-38d1bc61.js` copy comes from #290 at
`38d1bc61fe2d29157341c344cb7467f9ac074e1c`. The test checks its SHA-256 and uses the same
manifest and scope as the native preflight test there. This fixture does not require merging #290.
If a shared native transport is adopted later, one review can depend explicitly on both reviewed
heads via a separate composition ref, or the native transport can land first and the dependent
patch can be rebased. Neither requires changing an existing review's branch for this gate.

This covers the receiver-to-authority component boundary with local R2 and SQLite. It does not
qualify COUNT output, live STOP ordering or any provider.
