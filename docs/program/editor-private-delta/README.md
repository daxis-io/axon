# Private Delta reader trial in the Axon editor

The production editor opens a private table through Connect → Unity Catalog → exact snapshot → Connect catalog. Activate the table in the workspace and use Run. The existing reader remains the default. Build with `VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS=enabled` to include the reviewed facade assets. The qualification used loopback HTTPS, the production routing and headers, a test-only session broker and an authenticated MinIO bucket. The fixture rows and names below are synthetic.

## Source and shipped bytes

| Item | Revision or SHA-256 |
| --- | --- |
| Axon #174 base | `80e37070d5ddecd011a083714bfcadd90b9dbc46` |
| Clean editor build | `5b102225ee8fb3817f3ebf22cf7a70ca8edd8c0b` |
| Published #148 fixture and independent oracle | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Ordinary deltalake / deltalake-wasm | `a686c3be5720c036efb80dded5fdaa995ebaab0c` |
| Daxis core / Kernel | `fb524abf2c71227186560ea022fff78cc297c618` / `19267ad648d8b58f3afed256120d8c058a3ec8b3` |
| #174 package archive | `d881e9442e8b23d8422c697317c01c83cfa547f64c705fa3f4287deb1cfc709b` |
| Candidate WASM, decoded | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` |
| Matching bindgen JS | `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Delivered Brotli body | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` |
| SHA-256 of the complete dist file-digest manifest | `77a9a49a069eb0f1d743b103feabfc5e3088194f990d9498b28343f6ff162e62` |

All three browsers received the original **5,198,389-byte** module response with `Content-Encoding: br`. That leaves **1,093,067 bytes** under the 6 MiB candidate-module budget. Its decoded length is 38,730,156 bytes. The archive below includes the SHA-256 of every file in the trial dist, plus response digests and byte counts observed by the preview server. A build with the connector disabled omitted the candidate module and passed the bundled sample query in all three browsers.

The Vite builds used retained default-reader bindgen output from a checkout at `7e73b3f6a263e1cf6f26fb6b38b5cb5232c0df2c`. The default WASM and JS hashed to `a364659b9f0eac1c379ac623c6af04f8c1821cc25d3c7287263aa695720c4544` and `3e1174d2bee6d023f76e8ac9471743fa41f6968bc441a25dda5e4e1afa417a1b`. This run reused both Rust artifacts and rebuilt the production web bundle. See the reviewed [candidate package and build provenance](../../../poc/roeap-browser/kernel-candidate/README.md).

## What the browsers established

Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 drove the same Connect and Run controls. Each received the logical schema `id long nullable, value string nullable`. The materialized Plan reported `deltalake_core::delta_datafusion::table_provider::next::DeltaScan` and the requested version. The release entry point opens with `deltalake::open_table_with_version`, downcasts the provider and reads the returned table snapshot to produce that receipt. [Release facade](../../../poc/roeap-browser/src/browser.rs)

- The private bucket contains the #148 v5 V2 Parquet checkpoint and its sidecar. Commits 0–5 are absent. The v6 tail removes id 5, v7 adds it back, and a fixture-only v8 removes it again. For `SELECT id, value FROM orders WHERE id >= 4 ORDER BY id`, v6 yielded `(4, value_4)` and v7 yielded `(4, value_4), (5, value_5)`. The test derives expected rows from the pinned independent oracle. At v7 the scan read two of five data files. At v6 it read one.
- Anonymous list and data GET to the bucket returned 403. An unauthenticated broker plan returned 401. For each discovery and query the broker signed a real S3 ListObjectsV2 request, followed all three pages, checked the result against the Git tree and scoped the response to the requested version. Successful object reads included the checkpoint, sidecar and selected tail. The physical keys contain literal `%` and the observed S3 request paths contain `test%25file%25prefix`.
- A grant expired after a successful data range. Approval issued a new grant for the same execution, table ID, root and version, and the worker retried the exact failed range. Denial produced one failed history entry and zero result rows throughout the run. A distinct authorized `SELECT value FROM orders WHERE id = 5` then returned `value_5` in the same editor. Separate controls denied a changed pin, name, execution ID, outside key, future commit and removed data file.
- The browser obtained only a session-scoped grant. The worker held the grant and listing, while the editor persisted the catalog identity, pin and logical schema. MinIO credentials stayed inside the fixture's Python and MinIO processes. The archive contains allowlisted operation fields and synthetic paths, and the gate checks for session and grant values before writing.

## Costs from Connect

Counts below are observed per phase. Bytes are HTTP bodies. Browser and storage totals are separate hops and exclude headers and TLS. The local broker's S3 signing happened server-side. Table setup, anonymous-access probes and negative scope controls precede the measured Connect.

| Phase | Broker requests | Browser → broker bytes | Broker → browser bytes | S3 requests | S3 → broker bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Connect v7 | 6 | 83 | 39,050 | 7 | 40,874 |
| Run v7, approved refresh | 18 | 332 | 41,263 | 17 | 42,310 |
| Run v7, denied refresh | 10 | 237 | 39,257 | 9 | 40,882 |
| Recovery query v7 | 11 | 178 | 39,925 | 12 | 41,592 |
| Connect v6 | 5 | 83 | 38,408 | 6 | 40,342 |
| Run v6 | 10 | 178 | 39,283 | 11 | 41,060 |

Additional application traffic observed from a fresh browser context through the end of the approved query follows. Counts include the cold Connect and subsequent Run.

| Browser | Static/app requests | Static/app response bytes |
| --- | ---: | ---: |
| chromium | 21 | 10,689,813 |
| firefox | 19 | 5,478,187 |
| webkit | 19 | 10,676,498 |

Across both phases the broker handled 24 requests carrying 415 request-body bytes and 80,313 response-body bytes. MinIO served 24 requests carrying 83,184 response-body bytes.

In each trace, `operations` includes plan, discovery, object requests and refresh. `storageRequests` contains the corresponding upstream requests. `resources` includes actual application responses, including worker and WASM loads, grouped by phase. Browser cache behavior differs materially. Chromium and WebKit fetched the module again on the first Run in this preview, while Firefox reused it. [Bundle manifest and three browser receipts](receipts.tar.gz)

## Broker requirements for a hosted trial

A hosted trial requires an authorized same-origin broker and a signed-in project identity. The broker needs read-only access to a private test table with independently known versions and rows. This run supplied both pieces locally. Hosted identity, object-storage policy, browser session behavior, network costs and CDN Brotli delivery still need a separate hosted run.

1. `POST /v1/catalog/read-access-plan` takes `{fullName,snapshotVersion}` and the existing `x-daxis-request-id`. The trial requires an exact `x-axon-snapshot-version` response header. Return a confirmed, expiring `brokered_delta` / `delta_log` plan with a stable table ID and root. Bind object operations and renewals to the session, table, execution and snapshot. The broker must enforce permitted objects even when called directly.
2. The Daxis object-grant routes must supply a complete scoped log list, including checkpoint and sidecars, and support head and half-open range reads. Return strong ETags, sizes, and 206 byte bodies with matching ETag and Content-Range. The immutable #174 FetchObjectStore accepts one base URL and has no list operation. The worker primes the registered store from the broker listing and handles logical-root fetches through the existing object-grant client. The UI supplies no object inventory.
3. Return a typed `grant_expired` when a read may renew. A service denial or identity change ends the execution. For hosting qualification, the private fixture must permit deliberately delaying a range across expiry and independently approving or denying renewal for that execution.
4. The trial handles simple three-part table names and primitive boolean, numeric and text result columns. Cast other output types for preview. It rejects ambiguous percent-triplet transport paths because #174's URL builder cannot distinguish a literal triplet from an encoded character. The verified fixture exercises unambiguous literal percent signs. Log listing and priming costs grow with the authorized log. Repeated whole-module downloads and large log prefixes need measurement on the intended host.

## Local gate results

| Gate | Outcome |
| --- | --- |
| TypeScript and ESLint | `npm exec -- tsc --noEmit` and `npm run lint` passed for axon-web |
| Vitest | `npm test` passed all 699 collected cases across 74 files selected by the app config |
| SDK | `npm run test:sdk` passed all 159 collected cases in `axon-browser-sdk.spec.ts`, `object-storage.spec.ts` and `query-source.spec.ts` |
| Default reader on both builds | `production-bundle.spec.ts` passed in all three browsers, and `deployment-access.spec.ts` passed in Chromium, four cases per build |
| Private reader on the enabled build | `tests/private-delta/editor.mjs` passed the six measured phases and scope controls in each browser |
| Build provenance | Both build-output checks and exact clean-revision checks passed. All 56 trial dist files matched the archived manifest |
| Daxis and release verification | All 34 Daxis artifact hashes matched. The WASM workflow contract and its negative tests passed |

The Daxis checksum regeneration also corrected the base branch's stale digest for its existing `daxis-headless-query.ts`. Its source is identical to #174. Receipt archive SHA-256 is `76e08ad9bb0eeabdf0b0001889163905b4d6f8f0ac85cda959db2dd3a4a3b697`.

## Reproduce

Use Node 25.4.0, npm 11.7.0, the lockfile's Playwright browsers, `uv` with Python 3.11 and `minio` on PATH. The recorded server was MinIO RELEASE.2025-10-15T17-29-55Z. On macOS the harness uses a disposable sparse HFS+ image to satisfy MinIO's volume free-space floor. It mounts it only for the test and tears it down on exit.

```sh
# In an Axon checkout containing the PR and the #148 fixture revision.
git fetch origin 8d52f15dfd303e1dec500afc5fd4d3cc29d414e2
bash tests/conformance/verify_daxis_contract_artifacts.sh
bash tests/conformance/verify_wasm_release_workflows_test.sh
bash tests/conformance/verify_wasm_release_workflows.sh
cd apps/axon-web
npm ci
npx playwright install chromium firefox webkit
# For a cold checkout use the normal production build, which builds the default WASM.
VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS=enabled npm run build
npm run test:browser:private-delta
npm run test:browser:production-bundle
npm test
npm run test:sdk
npm run lint
```

The measured build used these commands with the verified `src/wasm` inputs already present.

```sh
npm run build:fixture
npm exec -- tsc --noEmit
env -u VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS npm exec -- vite build
test -z "$(find dist -name '*.wasm.br' -print)"
bash scripts/verify-build-output.sh dist
node --experimental-strip-types scripts/browser-runtime-build.ts verify dist "$(git rev-parse HEAD)"
npm run test:browser:production-bundle
VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS=enabled npm exec -- vite build
bash scripts/verify-build-output.sh dist
node --experimental-strip-types scripts/browser-runtime-build.ts verify dist "$(git rev-parse HEAD)"
npm run test:browser:private-delta
npm run test:browser:production-bundle
```

The default output directory is `.proof/editor-private/` at the repository root. Set `AXON_RECEIPTS` to select another directory. The production-bundle command covers the default reader in each browser and the existing deployment-bypass control in Chromium. The staged deployment workflow retains its previous Chromium scope. The private-data gate uses only the loopback broker and ephemeral storage and runs separately from deployment.
