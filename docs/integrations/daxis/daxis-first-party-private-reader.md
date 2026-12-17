# Daxis first-party private Delta reader (opt-in)

This is the smallest opt-in editor path for a Daxis-issued read-access plan. It reuses the
existing real-core worker (`apps/axon-web/src/brokered-delta-worker.ts`), the existing
`ReadAccessPlan` JSON shape, and the existing grant list/head/range/refresh routes. It adds one
policy authority value, `daxis`, and a build flag that only enables that domain.

The local trial uses a fixture broker and disposable loopback MinIO.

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
- The opt-in build shows the Daxis connector in the editor. Saved catalog metadata survives mode
  changes, and brokered query dispatch requires the current build's connector kind.

## Prerequisites to run the trial

1. Build with `VITE_AXON_DAXIS_FIRST_PARTY_READER=enabled` and
   `VITE_AXON_DAXIS_FIRST_PARTY_TARGET=https://<explicit-target-origin>`, and no BFF flag.
2. Serve the build from exactly that origin. A different origin fails before any plan request.
3. The Daxis side must serve `POST /v1/catalog/read-access-plan` and
   `POST /object-grants/<grantId>/{list,head,batch-sign}` and `GET /object-grants/<grantId>/range`
   on that origin, using the shapes in `docs/integrations/daxis/daxis-first-class-integration-examples/`.
4. The Daxis plan must set `policyAuthority.authority` to `daxis`. Use `not_confirmed` for
   `directExternalEngineRead` on the grant-proxy plan.

## Local browser fixture

From `apps/axon-web`, with the dependencies, Rust/WASM toolchain, Playwright browsers, and `uv`
available, build the default and first-party editor and run the fixture.

```bash
npm run build
VITE_AXON_DAXIS_FIRST_PARTY_READER=enabled \
  VITE_AXON_DAXIS_FIRST_PARTY_TARGET=https://127.0.0.1:4179 \
  npx --no-install vite build --outDir dist-daxis
node tests/private-delta/daxis-first-party.mjs chromium firefox webkit
```

The fixture checks Connect → Run against an enrolled snapshot, denial for an unenrolled table, a
foreign page and worker, mid-Run revocation, and recovery. It also checks that the default build
omits the Daxis connector. Set `AXON_RECEIPTS` to choose a location for the fixture receipt.

## `directExternalEngineRead` for `daxis`

The fixture sends `directExternalEngineRead: "not_confirmed"` for its Daxis plans.

- Consumers of `confirmed` are the direct-read paths only: `snapshotFromBrokeredDeltaReadPlan` in
  `apps/axon-web/src/axon-browser-sdk.ts` (signed-URL snapshot, used by `openUnityCatalogTable`), and
  `BrokeredDeltaReadPlan::to_browser_http_snapshot_descriptor` in `crates/query-contract/src/lib.rs`.
- Both direct-read converters reject Daxis plans even if they claim `confirmed`. The first-party
  worker (`brokered-delta-worker.ts`) reads through the grant proxy (list, head, range).
- The `readGrant` gate now requires `confirmed` only in the `external` domain (BFF, UC, mock). For the
  `daxis` domain, the gate instead requires the proxy routes (list, head, get, rangeGet, proxyRange),
  `delta_log` access mode, the exact table identity, the domain, and an unexpired grant.
- The existing `not_confirmed` value covers the proxy flow. Unity Catalog and Delta Sharing direct
  reads still require `confirmed`.

## Live-hosted limits

- Live Daxis policy, enrollment and authenticated sessions remain unverified.
- The CI workflow can package a staging candidate when manually dispatched with
  `daxis_first_party_target`. Hosted deployment and live policy qualification are separate gates.

## Remaining blocker

The actual hosted identity is still missing. The Daxis worker must supply, for an explicit target
origin, an authenticated same-origin session and enrolled test grants that return a `daxis`
authority plan. Until that exists, a live trial cannot be claimed.
