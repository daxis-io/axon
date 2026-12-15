# Daxis first-party private Delta reader (opt-in)

This is the smallest opt-in editor path for a Daxis-issued read-access plan. It reuses the
existing real-core worker (`apps/axon-web/src/brokered-delta-worker.ts`), the existing
`ReadAccessPlan` JSON shape, and the existing grant list/head/range/refresh routes. It adds one
policy authority value, `daxis`, and a build flag that only enables that domain.

It is not a hosted trial. It does not configure a Daxis policy service, a session, or any
credential. Nothing here is live policy.

## What changed

- Contracts: `policyAuthority.authority` now also accepts `daxis` in
  `crates/query-contract/schemas/read-access-plan.schema.json`, the Rust
  `PolicyAuthorityKind::Daxis`, and the TS `PolicyAuthorityKind`/`POLICY_AUTHORITY_KINDS`.
  The schema checksum line in `docs/release-gates/daxis-contract-artifacts.sha256` is updated for
  that one intentional change.
- Opt-in flag: `VITE_AXON_DAXIS_FIRST_PARTY_READER=enabled` with
  `VITE_AXON_DAXIS_FIRST_PARTY_TARGET=<explicit origin>`. Enabling it also emits the same pinned
  facade checksum pair as the BFF build. Setting it together with
  `VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS` fails the build.
- Domain separation: `readGrant(..., domain)` accepts only `authority === 'daxis'` when the domain
  is `daxis`, and rejects `daxis` in the `external` domain (BFF, Unity Catalog, mock broker). The
  worker takes its domain from its own build flags, so a page cannot choose it.
- Target binding: `assertDaxisFirstPartyOrigin` runs in `validateSelection`, before any plan
  request. The page origin must equal the explicit build target. Grant requests remain same-origin
  relative URLs with `redirect: 'error'`, so no other origin receives the session.
- Unchanged: Unity Catalog and Databricks cards, the BFF connector gate, and the mock/staging
  harness under `apps/axon-web/tests/private-delta/`.

## Prerequisites to run the trial

1. Build with `VITE_AXON_DAXIS_FIRST_PARTY_READER=enabled` and
   `VITE_AXON_DAXIS_FIRST_PARTY_TARGET=https://<explicit-target-origin>`, and no BFF flag.
2. Serve the build from exactly that origin. A different origin fails before any plan request.
3. The Daxis side must serve `POST /v1/catalog/read-access-plan` and
   `POST /object-grants/<grantId>/{list,head,batch-sign}` and `GET /object-grants/<grantId>/range`
   on that origin, using the shapes in `docs/integrations/daxis/daxis-first-class-integration-examples/`.
4. The Daxis plan must set `policyAuthority.authority` to `daxis` and `directExternalEngineRead`
   to `confirmed`. A plan with any other authority is refused in this domain.

## Verified here (no hosted credentials)

- `cargo shared test -p query-contract`: all suites pass, including
  `daxis_policy_authority_is_a_first_party_domain_on_the_wire_and_in_the_schema`.
- `npx vitest run src/services/daxis-first-party-reader.test.ts src/services/connector-features.test.ts src/services/brokered-grant.test.ts`: 16 tests pass.
  The reader suite drives the real `readGrant` and `createDaxisObjectGrantClient` against an
  in-process local test authority. It covers the exact snapshot, a non-enrolled table and a stale
  snapshot (both denied before any object route), domain separation in both directions,
  revocation surfacing as `grant_expired`, and recovery through a fresh grant.
  The authority is a test fixture. It is not live policy.
- `node --experimental-strip-types --test tests/private-delta/package-contract.test.mjs`: 5 pass,
  1 skips because `BROKER_COMMIT` is unset. The default build emits no facade, the daxis build
  emits only the pinned pair, and a combined or non-origin target fails.
- `npx tsc --noEmit`: no new errors. The remaining errors are missing `axon_web_wasm.js` glue
  (not built here) and one pre-existing `query.ts` error in an unchanged file.
- `eslint` and `prettier --check` pass on the changed files.

## `directExternalEngineRead` for `daxis`

The Daxis plan must send `directExternalEngineRead: "not_confirmed"`. That is the conservative,
evidence-accurate value: Daxis does not confirm direct external-engine reads.

- Consumers of `confirmed` are the direct-read paths only: `snapshotFromBrokeredDeltaReadPlan` in
  `apps/axon-web/src/axon-browser-sdk.ts` (signed-URL snapshot, used by `openUnityCatalogTable`), and
  `BrokeredDeltaReadPlan::to_browser_http_snapshot_descriptor` in `crates/query-contract/src/lib.rs`.
- The first-party worker (`brokered-delta-worker.ts`) never calls either. It reads only through the
  grant proxy (list, head, range), so it does not need `confirmed`.
- The `readGrant` gate now requires `confirmed` only in the `external` domain (BFF, UC, mock). For the
  `daxis` domain, the gate instead requires the proxy routes (list, head, get, rangeGet, proxyRange),
  `delta_log` access mode, the exact table identity, the domain, and an unexpired grant.
- The schema, Rust, and TS contracts are unchanged. `not_confirmed` was already a valid value, so no
  contract widening was needed. Unity Catalog and Delta Sharing still require `confirmed`.

## Live-hosted limits

- No hosted Daxis policy endpoint, enrolled identity, or session was exercised. The local
  authority is a fixture. Do not cite it as evidence of live policy.
- The browser end-to-end harness (`tests/private-delta/editor.mjs`) needs the wasm glue, a
  Playwright browser, and the MinIO fixture under `uv`. None was run here.
- No visible editor card was added. The trial is reachable through `discoverBrokeredTable`. A
  card would be a follow-up, kept separate from the Unity Catalog branch.
- The first-party build cannot be deployed from this change. Staging and production deploy and the
  protected CI candidate step are not touched.

## Remaining blocker

The actual hosted identity is still missing. The Daxis worker must supply, for an explicit target
origin, an authenticated same-origin session and enrolled test grants that return a `daxis`
authority plan. Until that exists, a live trial cannot be claimed.
