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

The workflow uploads the exact checkout and parent, build invocation and selected Cargo artifact,
executable and lockfile hashes, test output, and the joined receipt. The latter includes the
fixture and Worker module hashes, runtime versions, per-case HTTP replies, Store call counts,
durable state, R2 provenance, external traffic and listener shutdown. The test covers 33,315 and
33,316 bytes, same-execution replay, a real conditional collision, R2 STOP preflight, SQLite STOP
refusal and an unusable Store acknowledgement after a real PUT.

The branch is stacked directly on #295 at `4bb323a1dbe37656b664461f635598468c3932d7`.
The byte-for-byte `fixtures/count-scoped-preflight-38d1bc61.js` copy comes from #290 at
`38d1bc61fe2d29157341c344cb7467f9ac074e1c`. The test checks its SHA-256 and uses the same
manifest and scope as the native preflight test there. This fixture does not require merging #290.
If a shared native transport is adopted later, one review can depend explicitly on both reviewed
heads via a separate composition ref, or the native transport can land first and the dependent
patch can be rebased. Neither requires changing an existing review's branch for this gate.

This covers the receiver-to-authority component boundary with local R2 and SQLite. It does not
qualify COUNT output, live STOP ordering or any provider.
