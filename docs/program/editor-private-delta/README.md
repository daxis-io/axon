# Private Delta reader trial in the Axon editor

The production editor opens a private table through Connect → Unity Catalog → exact snapshot → Connect catalog. Activate the table in the workspace and use Run. The existing reader remains the default. Build with `VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS=enabled` to include the reviewed facade assets. The qualification used loopback HTTPS, the production routing and headers, a test-only session broker and an authenticated MinIO bucket. The fixture rows and names below are synthetic.

## Source and shipped bytes

| Item | Revision or SHA-256 |
| --- | --- |
| Axon #174 base | `80e37070d5ddecd011a083714bfcadd90b9dbc46` |
| Clean editor build | `f4b6516a33259a9b1806e24607df16cfaac8fbd6` |
| Published #148 fixture and independent oracle | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Ordinary deltalake / deltalake-wasm | `a686c3be5720c036efb80dded5fdaa995ebaab0c` |
| Daxis core / Kernel | `fb524abf2c71227186560ea022fff78cc297c618` / `19267ad648d8b58f3afed256120d8c058a3ec8b3` |
| #174 package archive | `d881e9442e8b23d8422c697317c01c83cfa547f64c705fa3f4287deb1cfc709b` |
| Candidate WASM, decoded | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` |
| Matching bindgen JS | `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Delivered Brotli body | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` |
| SHA-256 of the complete dist file-digest manifest | `ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a` |

All three browsers received the original **5,198,389-byte** module response with `Content-Encoding: br`. That leaves **1,093,067 bytes** under the 6 MiB candidate-module budget. Its decoded length is 38,730,156 bytes. The archive below includes the SHA-256 of every file in the trial dist, plus response digests and byte counts observed by the preview server. A build with the connector disabled omitted the candidate module and passed the bundled sample query in all three browsers.

The Vite builds used retained default-reader bindgen output from a checkout at `7e73b3f6a263e1cf6f26fb6b38b5cb5232c0df2c`. The default WASM and JS hashed to `a364659b9f0eac1c379ac623c6af04f8c1821cc25d3c7287263aa695720c4544` and `3e1174d2bee6d023f76e8ac9471743fa41f6968bc441a25dda5e4e1afa417a1b`. This run reused both Rust artifacts and rebuilt the production web bundle. See the reviewed [candidate package and build provenance](../../../poc/roeap-browser/kernel-candidate/README.md).

## What the browsers established

Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 drove the same Connect and Run controls. Each received the logical schema `id long nullable, value string nullable`. The materialized Plan reported `deltalake_core::delta_datafusion::table_provider::next::DeltaScan` and the requested version. The release entry point opens with `deltalake::open_table_with_version`, downcasts the provider and reads the returned table snapshot to produce that receipt. [Release facade](../../../poc/roeap-browser/src/browser.rs)

- The private bucket contains the #148 v5 V2 Parquet checkpoint and its sidecar. Commits 0–5 are absent. The v6 tail removes id 5, v7 adds it back, and a fixture-only v8 removes it again. For `SELECT id, value FROM orders WHERE id >= 4 ORDER BY id`, v6 yielded `(4, value_4)` and v7 yielded `(4, value_4), (5, value_5)`. The test derives expected rows and column order from the pinned independent oracle. At v7 the scan read two of five data files. At v6 it read one.
- Anonymous list and data GET to the bucket returned 403. An unauthenticated broker plan returned 401. The test broker first denied a v6 snapshot grant access to the v7 commit and removed file. A separate table-scoped v6 grant listed v6, v7 and v8, and returned the genuine v7 and v8 commit bodies over authenticated S3 ranges. Their digests matched the fixture. Each measured Connect and Run used this table scope. Each listed all three commits across three signed MinIO listing pages and preserved the checkpoint and sidecar. The worker omitted top-level log versions beyond the requested pin from the eager #174 priming manifest. The v6 Connect and Run issued zero later-commit GETs at both hops. Successful object reads included the checkpoint, sidecar and selected tail. The physical keys contain literal `%` and the observed S3 request paths contain `test%25file%25prefix`.
- A grant expired after a successful data range. Approval issued a new grant for the same execution, table ID, root and version, and the worker retried the exact failed range. Denial produced one failed history entry and zero result rows throughout the run. A distinct authorized `SELECT value FROM orders WHERE id = 5` then returned `value_5` in the same editor. Both scope modes rejected an outside key. Renewal controls rejected a changed pin or table name. A grant rejected an object request bearing another execution ID. Reconnecting in the same mounted editor hid the completed v7 result when the pin switched to v6, before another Run.
- The browser obtained only a session-scoped grant. The worker held the grant and listing, while the editor persisted the catalog identity, pin and logical schema. MinIO credentials stayed inside the fixture's Python and MinIO processes. The archive contains allowlisted operation fields and synthetic paths, and the gate checks for session and grant values before writing.

### Run IPC and regression controls

A one-shot Playwright observer copied the terminal IPC message from the production private worker handling the clicked Run. The browser context restored its original Worker constructor on that worker's creation. The gate passed the copy in memory to PyArrow 22.0.0. PyArrow checked field names, order and logical types against #148's `expected_columns` and `logical_schema`. The original v5 checkpoint metadata supplied nullability, which the JSON oracle omits. The expected Arrow fields were signed `int64` and `string_view`, both nullable. The gate checked decoded values and the grid's column labels, displayed types and values separately. Receipts retain IPC digests, schema and counts. Raw IPC and rows stay out of the logs and archive.

| Run | Rows | IPC bytes | IPC SHA-256 |
| --- | ---: | ---: | --- |
| v7 approved | 2 | 712 | `2073e059014c218f174984fb593d103bd8010c12338927192a932fa054a6291e` |
| v7 recovery | 1 | 456 | `2c5aea2445de17e74969cafe87ab07b4cba846c1825fe61bd560b141fea4ff12` |
| v6 pinned | 1 | 712 | `2a5ee489b5ea297931c49f439c95e385c01819126d6f1e497b7b4ffbe71c3de9` |

For each browser, the PyArrow oracle rejected four re-encoded copies of the two-column result with a text id, renamed id, reversed fields, and required id. The denied Run returned no IPC message. `private-execution-ownership.test.ts` exercises actual private-read resolution and admission with a worker double. Abort, rejection and replay before launch each terminated the worker exactly once with no query command.

Three local mutation controls reproduced the regressions. Omitting final worker teardown left the rejected and replayed workers live. Passing the full v6 listing to eager priming produced a v7 GET. Removing the result-identity guard left one v7 row under the v6 pin before Run.

## Costs from Connect

Counts below are observed per phase. Bytes are HTTP bodies. Browser and storage totals are separate hops and exclude headers and TLS. The local broker's S3 signing happened server-side. Table setup, anonymous-access probes and direct scope controls (including the two later-commit GETs) precede the measured Connect.

| Phase | Broker requests | Browser → broker bytes | Broker → browser bytes | S3 requests | S3 → broker bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Connect v7 | 6 | 83 | 39,160 | 7 | 40,874 |
| Run v7, approved refresh | 18 | 332 | 41,373 | 17 | 42,310 |
| Run v7, denied refresh | 10 | 237 | 39,367 | 9 | 40,882 |
| Recovery query v7 | 11 | 178 | 40,035 | 12 | 41,592 |
| Connect v6 | 5 | 83 | 38,628 | 6 | 40,342 |
| Run v6 | 10 | 178 | 39,503 | 11 | 41,060 |

Additional application traffic observed from a fresh browser context through the end of the approved query follows. Counts include the cold Connect and subsequent Run.

| Browser | Static/app requests | Static/app response bytes |
| --- | ---: | ---: |
| chromium | 21 | 10,690,005 |
| firefox | 19 | 5,478,337 |
| webkit | 19 | 10,676,648 |

Across both phases the broker handled 24 requests carrying 415 request-body bytes and 80,533 response-body bytes. MinIO served 24 requests carrying 83,184 response-body bytes.

In each trace, `operations` includes plan, discovery, object requests and refresh. `storageRequests` contains the corresponding upstream requests. `resources` includes actual application responses, including worker and WASM loads, grouped by phase. The preview server delivered the Brotli module in all six measured phases for Chromium and WebKit and only during the initial Connect for Firefox. These are HTTP body observations. The gate did not instrument per-worker WASM compilation or hosted cache behavior. [Bundle manifest and three browser receipts](receipts.tar.gz)

## Broker requirements for a hosted trial

A hosted trial requires an authorized same-origin broker and a signed-in project identity. The broker needs read-only access to a private test table with independently known versions and rows. This run supplied both pieces locally. Hosted identity, object-storage policy, browser session behavior, network costs and CDN Brotli delivery still need a separate hosted run.

1. `POST /v1/catalog/read-access-plan` takes `{fullName,snapshotVersion}` and the existing `x-daxis-request-id`. The trial requires an exact `x-axon-snapshot-version` response header. Return a confirmed, expiring `brokered_delta` / `delta_log` plan with a stable table ID and root. Bind object operations and renewals to the session, table, execution and snapshot. The broker must enforce permitted objects even when called directly.
2. The Daxis object-grant routes must supply a complete scoped log list, including checkpoint and sidecars, and support head and half-open range reads. Return strong ETags, sizes, and 206 byte bodies with matching ETag and Content-Range. The immutable #174 FetchObjectStore accepts one base URL and has no list operation. The worker primes the registered store from the broker listing and handles logical-root fetches through the existing object-grant client. The UI supplies no object inventory. Grant scope is a server policy decision. The client-side priming bound limits work and cannot authorize an object.
3. Return a typed `grant_expired` when a read may renew. A service denial or identity change ends the execution. For hosting qualification, the private fixture must permit deliberately delaying a range across expiry and independently approving or denying renewal for that execution.

### Trial limits

The trial handles simple three-part names and a 500-row result page with one extra row to detect overflow. The facade supplies no verifiable ordering keys for subsequent pages. Preview supports nulls, booleans, integers, floating-point numbers and UTF-8 text. Cast other output types to text for preview.

The worker rejects ambiguous percent-triplet transport paths because #174's URL builder cannot distinguish a literal triplet from an encoded character. The verified fixture exercises unambiguous literal percent signs. Log listing and priming costs grow with the authorized log.

The browser compares grant expiry timestamps with its wall clock. Clock skew or a slow initial read can expire a grant before admission. The 4.5-second first grant in the expiry gate assumes a first successful data range before expiry. Hosted qualification needs controlled grant lifetimes, aligned clocks, and a separate measurement of CDN requests and worker compilation.

## Local gate results

| Gate | Outcome |
| --- | --- |
| TypeScript and ESLint | `npm exec -- tsc --noEmit` and `npm run lint` passed for axon-web |
| Vitest | `npm test` passed all 702 collected cases across 75 files selected by the app config |
| SDK | `npm run test:sdk` passed all 159 collected cases in `axon-browser-sdk.spec.ts`, `object-storage.spec.ts` and `query-source.spec.ts` |
| Default reader on both builds | `production-bundle.spec.ts` passed in all three browsers, and `deployment-access.spec.ts` passed in Chromium, four cases per build |
| Private reader on the enabled build | `tests/private-delta/editor.mjs` passed the six measured phases, table-scope controls and PyArrow oracle in each browser |
| Build provenance | Both build-output checks and exact clean-revision checks passed. All 56 trial dist files matched the archived manifest |
| Daxis and release verification | All 34 Daxis artifact hashes matched. The WASM workflow contract and its negative tests passed |

The Daxis checksum regeneration also corrected the base branch's stale digest for its existing `daxis-headless-query.ts`. Its source is identical to #174. Receipt archive SHA-256 is `23f0c04d25569dfc2fc1ea0d76351bb991badebd792a3552fafcb54caa1db60d`.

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
npm exec -- vitest run src/editor/private-execution-ownership.test.ts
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

## Run against a signed-in staging origin

The hosted command drives the production Connect and Run controls at an operator-supplied origin. It starts no preview, broker or storage. Run one browser from `apps/axon-web` with Node 25, the locked Playwright installation, `uv`/PyArrow and the #148 Git object available. Omit the browser argument to run Chromium, Firefox and WebKit serially.

```sh
cd apps/axon-web
PLAYWRIGHT_BASE_URL=https://staging.example.org \
AXON_PRIVATE_TABLE=project.analytics.orders \
AXON_PRIVATE_SESSION_FILE=/secure/staging/project-session.json \
npm run test:browser:private-delta:hosted -- chromium
```

### Inputs for the staging owner

1. Serve the immutable #175 **enabled dist**, clean source `f4b6516a33259a9b1806e24607df16cfaac8fbd6`, manifest SHA-256 `ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a`. The runner obtains its expected manifest from the checked-in receipt archive. Before reading the project session it fetches the runtime manifest, both HTML routes and every file under `assets/`. Each response must match the recorded bytes. Serve the candidate `/assets/delta-facade-26909a99f44e0a05.wasm.br` as `application/wasm` with `Content-Encoding: br`. Its 5,198,389-byte wire body hashes to `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1`. The decoded module hashes to `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a`. The companion JS hashes to `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651`.
2. Supply the bare HTTPS origin and the three-part name of a read-only private copy of the #148 checkpoint/sidecar fixture at `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`, with the genuine v6 removal and v7 restoration. Route discovery and grant-bound object requests to the same-origin service described above. A plan request without the project session must return 401 or 403. The ordinary hosted browser check accepts a plan labeled Unity Catalog or Delta Sharing. Its receipt marks provider evidence incomplete.
3. Supply a short-lived, dedicated, signed-in **project** session as a regular JSON file owned by the runner user, mode 0600. Deliver credentials privately. Use this shape with an exact origin match. The runner installs only the name/value pairs as host-scoped, secure, HttpOnly cookies in a fresh context.

   ```json
   {"origin":"https://staging.example.org","cookies":[{"name":"project_session","value":"<short-lived value>"}]}
   ```

4. If static assets also require deployment protection, supply a separate outer-access cookie file of the same format via `AXON_DEPLOYMENT_COOKIE_FILE`, or provide `VERCEL_AUTOMATION_BYPASS_SECRET` in the runner environment for Vercel protection. Outer access must permit build inspection and leave the private broker closed without the project session. Vercel's header is used for direct same-origin probes and exchanged for a browser cookie without following the redirect. Browser traffic uses an exact-host-and-port TLS tunnel allowlist so workers retain the native HTTP cache. [Vercel automation bypass](https://vercel.com/docs/deployment-protection/methods-to-bypass-deployment-protection/protection-bypass-automation)
5. For controlled renewal or service measurements, supply the **absolute executable path** of the staging owner's adapter in `AXON_PRIVATE_CONTROL`. The runner works without an adapter and marks these gates unavailable.

For the independent Unity Catalog S3 read gate, follow the [UC staging trial runbook](./uc-read.md). Delta Sharing entitlement conformance remains open.

### Hosted staging test-broker mode

The ordinary hosted gate requires a Unity Catalog or Delta Sharing plan. The explicit `--staging-test-broker` trial requires `mock_broker` and classifies its receipts as `hosted-staging-test-broker`. Those receipts qualify the protected preview and private storage with the first-party staging broker. Unity Catalog, Delta Sharing and production identity conformance require separate runs.

The operator supplies the exact immutable preview origin, a successfully completed staging verifier receipt and its independently confirmed SHA-256. The runner checks the receipt digest, exact origin, staging project/team hostname, broker revision, authority, fixture, table and pinned app manifest before reading either cookie file. It requires verified status and affirmative provider, stack, root and fixture comparisons. The start and end provider snapshots and broker health must agree on the deployment ID and broker revision. Both cookie files must carry that same `deploymentId` alongside their exact `origin`. The browser runner independently checks the served bytes, anonymous broker denial and the actual signed-in plan. This mode requires deployment cookies, a scoped project session and the one-shot renewal adapter. The approved and denied Runs must both return correlated broker evidence.

From `apps/axon-web`, use Node 25.4.0 and the operator-supplied inputs below. Omit a browser argument for a serial run in all three engines. Set the receipt digest from the verified operator handoff. If the corrected adapter uses a separate operator directory, pass its `AXON_STAGING_OPERATOR_DIR` explicitly to `env`. Only the control subprocess receives that setting.

```sh
env -i HOME="$HOME" PATH="$NODE_BIN:$HOME/.local/bin:/usr/bin:/bin:/usr/sbin:/sbin" \
  TMPDIR="$TMPDIR" UV_OFFLINE=1 PLAYWRIGHT_BASE_URL="$VERIFIED_PREVIEW_ORIGIN" \
  AXON_PRIVATE_TABLE=axon_staging.analytics.orders \
  AXON_STAGING_VERIFICATION_FILE="$VERIFICATION_FILE" \
  AXON_STAGING_VERIFICATION_SHA256="$VERIFIED_RECEIPT_SHA256" \
  AXON_DEPLOYMENT_COOKIE_FILE="$DEPLOYMENT_COOKIE_FILE" \
  AXON_PRIVATE_SESSION_FILE="$PROJECT_SESSION_FILE" AXON_PRIVATE_CONTROL="$CONTROL_ADAPTER" \
  AXON_RECEIPTS="$PRIVATE_OUTPUT_DIR" "$NODE_BIN/node" tests/private-delta/hosted.mjs --staging-test-broker
```

### Control and evidence contract

The executable reads one JSON object on stdin per invocation. All calls include `origin` and `fullName`. It has 30 seconds to act or return evidence. A nonzero exit fails the run. The runner captures both output streams and writes only allowlisted fields to receipts. The adapter obtains its own staging control and log access.

| Action | Additional inputs | Required behavior/output |
| --- | --- | --- |
| `capabilities` | None | Return `{"renewal":true}` for real, session-scoped expiry/approve/deny controls. Return `{"renewal":false}` for measurements alone. |
| `arm` | `browser`, `snapshotVersion:7`, `phase` equal to `approved` or `denied` | Apply a one-shot control to this session's next Run. Allow one successful data range, expire the grant during a later range, then approve or deny the renewal. Clear the control after use and bound its lifetime if the Run never starts. Exit successfully once armed. |
| `collect` | `browser`, `phase`, `snapshotVersion`, `requestIds`, `startedAtMs`, `endedAtMs` | Return observed `requestIds`, ordered broker `operations` for the renewal phases, and optional `layers`. IDs come from the actual browser worker's open command and match the broker's `x-daxis-request-id`. Times are Unix epoch milliseconds. |

With renewal enabled the phases are `connect`, `approved`, `denied`, `recovery`, `before-connect` and `before`. Without renewal the two Runs are `v7` and `before` (v6). For either renewal phase return ordered operations for exactly the Run's execution. Each operation has `requestId`, `snapshotVersion`, `action` (`plan` or `range`), HTTP `status` and grant `generation` (1 initially, 2 on renewal). Ranges also carry `path`, integer `start`, exclusive `end`, and the broker error `code` on expiry. A consistent non-secret path digest is acceptable for data objects. Retain the `_delta_log/` prefix for log objects so a metadata read cannot stand in for a data read. The gate checks typed expiry after a successful data range, a single renewal decision and the exact generation-2 retry on approval. Denial must fail the actual Run with one history error, zero IPC and zero published rows. A different authorized Run must then recover.

For each available layer (`broker`, `storage`, `cdn`), return `{"requests":N,"requestBodyBytes":N,"responseBodyBytes":N}` under `layers`. Use real correlated service logs for the dedicated session and phase. Count HTTP body bytes separately for each hop. Exclude fixture setup, preflight, the access probes, control calls and other sessions. Omit a layer when any of its counters or correlation is unavailable. A null receipt entry means unmeasured. The adapter is the trust boundary for service telemetry. The browser independently checks the v7 and v6 DeltaScan plans, the displayed schema/rows and the clicked Run's IPC against PyArrow.

Receipts go in a fresh subdirectory beneath `.proof/editor-private/hosted/`, or `AXON_RECEIPTS`. Worker Resource Timing entries record transfer, encoded and decoded sizes and resource duration where exposed. A positive decoded size with zero transfer can show cache reuse. An all-zero size tuple cannot establish a cache hit. HTTP status, Brotli and recognized CDN cache headers are recorded when the browser exposes them. The pinned bindgen build exposes no separate compilation interval. Overall resource or Run duration cannot supply it.

### Publish a sanitized three-engine summary

From `apps/axon-web`, run the offline redactor on the private directory containing the three completed engine JSON files. Supply the commit used to launch the runner and the independently confirmed verification digest. Write the summary to a new file. The raw files remain private.

```sh
python3 tests/private-delta/summarize_hosted.py "$COMPLETED_RECEIPT_DIR" \
  "$RUNNER_COMMIT" "$VERIFIED_RECEIPT_SHA256" > "$SUMMARY_JSON"
```

Each engine entry carries its source receipt digest. The `browser` section preserves that engine's IPC hashes, row counts, denial history, worker resource timings and visible HTTP status counts. `brokerCorrelated` carries the runner's checked renewal verdict and per-phase service counters. The anonymous-plan status comes from the runner's preflight. Missing status observations and unavailable counters remain null. The runner commit is operator-supplied. The redactor checks agreement on the application, fixture, broker and verification pins, and rejects an incomplete three-engine set before emitting JSON. Partial receipts remain private evidence of the interrupted trial.

### Validate the runner using the retained dist

Use Node 25.4.0 and extract [opt-in build 16557508256](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16557508256) into `apps/axon-web/dist`. The command selects this build with `AXON_STAGING_BUILD_SOURCE` unset. To validate another retained build, set that variable to its registered commit and use the corresponding dist. The runtime commit and served files must match the selected pin.

```sh
cd apps/axon-web
UV_OFFLINE=1 node tests/private-delta/hosted-validation.mjs chromium
```

This deterministic command uses the existing loopback MinIO fixture, a simulated outer protection cookie and the production dist. It checks mismatched-artifact rejection before project access, origin confinement, v7/v6 IPC, expiry and denied recovery. Omit `chromium` for all three engines. Its receipts are labelled `loopback-runner-validation` and the command prints their temporary directory. For the original six-phase local qualification use `npm run test:browser:private-delta -- chromium`.

### Final hosted staging trial, broker `48e09d9`

On December 6, 2026, Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 completed the signed-in production Connect → Run flow for `axon_staging.analytics.orders` on the protected immutable preview and private S3. The three-engine gate passed for **hosted staging test-broker** with authority `mock_broker`. The [sanitized final receipt](./hosted-staging-48e09d9.json) has SHA-256 `e6b1c0a12d64c7ef9cea0908bb783af5f74831e10a65ef2a794da3782c007c14`. It includes each original receipt digest.

| Identity | Verified value |
| --- | --- |
| Runner and redactor commit | `0a87ff4169e32bce6755bd7ad991941dd531fc15` |
| Served application | `f4b6516a33259a9b1806e24607df16cfaac8fbd6` |
| Broker commit | `48e09d9bd5f820b47ffe900643503d5dfa83239c` |
| Fixture revision | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Operator verification SHA-256 | `5b01c84ec8cb49dcb2df73c52e6e032c320c830eabf6facc99206d48b7795e49` |

The private and repository verifier copies matched the operator pin, all 14 comparisons passed, and the adapter's live provider lookup matched the supplied immutable origin, deployment ID and broker commit. The runner verified 24 served build paths before project sign-in. Its anonymous broker preflight returned 401.

**Correlated broker evidence.** For each engine, a successful first-generation data range preceded a typed `403 grant_expired`. On approval, the runner checked that the second generation returned 206 for the same object and byte interval. In a separate Run, renewal after expiry returned 403. Both phases passed the checks for recorded service failures.

**Browser and independent IPC evidence.** Each editor showed the requested v7 and v6 DeltaScan plans. The denied Run produced one failed history entry, zero published rows and zero IPC messages. A different authorized query recovered. Reconnecting to v6 cleared the prior result. Each browser's same-origin `/v1/` listener counted two 200s during approval, then one 200 and one 403 during denial. The table shows the independent PyArrow results on the IPC captured from each clicked Run.

| Run | Rows | IPC bytes | SHA-256 in all three engines |
| --- | ---: | ---: | --- |
| v7 approved | 2 | 712 | `2073e059014c218f174984fb593d103bd8010c12338927192a932fa054a6291e` |
| v7 recovery | 1 | 456 | `2c5aea2445de17e74969cafe87ab07b4cba846c1825fe61bd560b141fea4ff12` |
| v6 pinned | 1 | 712 | `2a5ee489b5ea297931c49f439c95e385c01819126d6f1e497b7b4ffbe71c3de9` |

**Service and module measurements.** Per engine, the six phases produced 60 broker requests, 1,131 broker request-body bytes and 238,437 broker response-body bytes. The broker's S3 client recorded 62 upstream requests and 251,830 response-body bytes. The adapter supplies zero request-body bytes for these bodyless S3 reads. The receipt includes the counts per phase.

| Engine | First Connect worker | Five subsequent worker loads |
| --- | --- | --- |
| Chromium | 5,198,689 transfer / 5,198,389 encoded / 38,730,156 decoded bytes | Zero transfer, positive body sizes and delivery type `cache` |
| Firefox | Same three sizes as Chromium | Zero transfer and positive body sizes |
| WebKit | All three sizes zero | All three sizes zero throughout, client-cache reuse indeterminate |

All three browsers exposed HTTP 200, Brotli and `x-vercel-cache: HIT` for six module responses. Cached responses can repeat that header. CDN service counters and isolated WebAssembly compilation time remain unavailable. Worker resource durations are retained per observation.

**Independent coverage.** Both loopback browser gates passed in all three engines at the runner commit. The local hosted validation rejected a mismatched served module before any broker request. Separately, `node --test infra/staging/private-editor/test/state.test.mjs` passed all 27 deterministic cases against the broker source above. Current-generation enforcement, terminal denial with a live prior grant and concurrent admission are covered by those in-memory tests. The hosted run exercised sequential expiry. Real Unity Catalog and Delta Sharing entitlement conformance remains open. [Broker state tests](https://github.com/daxis-io/axon/blob/48e09d9bd5f820b47ffe900643503d5dfa83239c/infra/staging/private-editor/test/state.test.mjs)

**Reproduce on the same active deployment.** Use the retained dependencies, browsers, fixture and Node 25.4.0. From `apps/axon-web` at the runner commit, set `OPERATOR_DIR` to the private staging handoff directory, `STAGING_WORKTREE` to the corrected broker checkout and `PRIVATE_OUTPUT_DIR` to a new private output directory. The adapter uses the standard operator directory under the user's home. For a nonstandard location add `AXON_STAGING_OPERATOR_DIR="$OPERATOR_DIR"` to the environment below.

```sh
umask 077
test "$(git rev-parse HEAD)" = 0a87ff4169e32bce6755bd7ad991941dd531fc15 || exit 1
git -C "$STAGING_WORKTREE" diff --quiet 48e09d9bd5f820b47ffe900643503d5dfa83239c -- \
  infra/staging/private-editor/control.mjs infra/staging/private-editor/binding.mjs \
  infra/staging/private-editor/operator-files.mjs || exit 1
NODE_BIN=/opt/homebrew/Cellar/node/25.4.0/bin
env -i HOME="$HOME" PATH="$NODE_BIN:$HOME/.local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin" \
  TMPDIR="$TMPDIR" UV_OFFLINE=1 \
  PLAYWRIGHT_BASE_URL=https://axon-private-editor-staging-alsd9zrin-daxis-tech.vercel.app \
  AXON_PRIVATE_TABLE=axon_staging.analytics.orders \
  AXON_STAGING_VERIFICATION_FILE="$OPERATOR_DIR/verification.json" \
  AXON_STAGING_VERIFICATION_SHA256=5b01c84ec8cb49dcb2df73c52e6e032c320c830eabf6facc99206d48b7795e49 \
  AXON_PRIVATE_SESSION_FILE="$OPERATOR_DIR/session.json" \
  AXON_DEPLOYMENT_COOKIE_FILE="$OPERATOR_DIR/deployment-cookies.json" \
  AXON_PRIVATE_CONTROL="$STAGING_WORKTREE/infra/staging/private-editor/control.mjs" \
  AXON_RECEIPTS="$PRIVATE_OUTPUT_DIR" "$NODE_BIN/node" tests/private-delta/hosted.mjs --staging-test-broker
```

To independently regenerate the public summary from the completed private run, set `COMPLETED_RECEIPT_DIR` to its three-engine output directory:

```sh
python3 tests/private-delta/summarize_hosted.py "$COMPLETED_RECEIPT_DIR" \
  0a87ff4169e32bce6755bd7ad991941dd531fc15 \
  5b01c84ec8cb49dcb2df73c52e6e032c320c830eabf6facc99206d48b7795e49 | shasum -a 256
```

### Recorded three-browser staging trial, broker `75ff1795`

On December 6, 2026 the signed-in production Connect → Run flow completed on the protected Vercel preview and private S3 fixture in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0. The authenticated authority was `mock_broker`. Coverage is **hosted staging test-broker, sequential renewal after expiry**. At the time of this trial, final broker sign-off was pending. Terminal denial while an old grant is live, concurrent range reservation, and real Unity Catalog or Delta Sharing entitlements remain unexercised.

The committed runner was `a5ac72de2097ae950e694d57810caf40898e482d`. All three receipts bind the same clean application `f4b6516a33259a9b1806e24607df16cfaac8fbd6`, fixture `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` and broker `75ff17955763c40dce5ce3d92fa4ae0c933c2c03`. Each trial verified the 24 served build paths before project sign-in. Without the project session the broker returned 401.

For each engine, the runner checked correlated broker operations for a successful first-generation data range, a typed `403 grant_expired` on a later range, and one approved renewal followed by a 206 for the same object and byte interval on generation two. In the separate denial case, the broker records showed a 403 renewal decision after expiry. All three runs passed the check for service failures in those renewal records. The private receipts retain the verdict and per-phase counters. They omit the underlying operation records, object keys and byte offsets.

In each browser the denied Run produced one failed history entry, zero published rows and zero IPC messages. The next authorized query recovered, and reconnecting to v6 cleared the v7 rows. Each browser's same-origin `/v1/` response listener counted two HTTP 200s during approval, and one 200 and one 403 during denial. These are counts by phase. The listener does not attribute an individual response to a grant generation or byte range.

| Independent PyArrow result | Rows | IPC bytes | SHA-256 |
| --- | ---: | ---: | --- |
| v7 approved | 2 | 712 | `2073e059014c218f174984fb593d103bd8010c12338927192a932fa054a6291e` |
| v7 recovery | 1 | 456 | `2c5aea2445de17e74969cafe87ab07b4cba846c1825fe61bd560b141fea4ff12` |
| v6 pinned | 1 | 712 | `2a5ee489b5ea297931c49f439c95e385c01819126d6f1e497b7b4ffbe71c3de9` |

Service counts matched across engines. Each six-phase trial produced 60 broker requests (1,131 request-body bytes and 238,437 response-body bytes) and 62 upstream S3 requests with 251,830 response-body bytes. The storage request count and response-body bytes come from the broker's S3 client. Its read requests are bodyless by construction, so the adapter supplies zero for request-body bytes. The per-phase counts, independent IPC schema controls, worker timings and original receipt digests are in the [sanitized receipt](./hosted-staging-75ff179.json), SHA-256 `4c57cda1ce524181eccb39c1e98a934db765fe2ea5f8830077358fa9e34bd9ae`.

| Worker module observation | Chromium | Firefox | WebKit |
| --- | --- | --- | --- |
| First Connect transfer / encoded / decoded bytes | 5,198,689 / 5,198,389 / 38,730,156 | Same as Chromium | All zero |
| Five subsequent worker loads | Zero transfer, positive body sizes, delivery type `cache` | Zero transfer, positive body sizes | All zero, client-cache behavior indeterminate |
| Six browser-visible responses | 200, Brotli, `x-vercel-cache: HIT` | Same as Chromium | Same as Chromium |

CDN service counters and isolated WebAssembly compilation time were unavailable. A cached HTTP response can repeat a previous CDN header. Those headers cannot measure round trips to the edge.

**Reproduce this trial.** Use the retained app dependencies, browsers and fixture at the runner commit above. Set `NODE_BIN` to the Node 25.4.0 bin directory. Supply `OPERATOR_DIR` with the private handoff files, `STAGING_WORKTREE` with the matching adapter, and a new owner-only `PRIVATE_OUTPUT_DIR`. From `apps/axon-web` run:

```sh
umask 077
test "$(git rev-parse HEAD)" = a5ac72de2097ae950e694d57810caf40898e482d || exit 1
broker=75ff17955763c40dce5ce3d92fa4ae0c933c2c03
git -C "$STAGING_WORKTREE" diff --quiet "$broker" -- \
  infra/staging/private-editor/control.mjs infra/staging/private-editor/binding.mjs \
  infra/staging/private-editor/operator-files.mjs || exit 1
origin=https://axon-private-editor-staging-r0iv3rymz-daxis-tech.vercel.app
env -i HOME="$HOME" PATH="$NODE_BIN:$HOME/.local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin" \
  TMPDIR="$TMPDIR" UV_OFFLINE=1 PLAYWRIGHT_BASE_URL="$origin" \
  AXON_PRIVATE_TABLE=axon_staging.analytics.orders \
  AXON_STAGING_VERIFICATION_FILE="$OPERATOR_DIR/verification.json" \
  AXON_STAGING_VERIFICATION_SHA256=91225af69f3e0aa0a893156539907c6a5da9e126898cce470c07f50e1384b15c \
  AXON_PRIVATE_SESSION_FILE="$OPERATOR_DIR/session.json" \
  AXON_DEPLOYMENT_COOKIE_FILE="$OPERATOR_DIR/deployment-cookies.json" \
  AXON_STAGING_OPERATOR_DIR="$OPERATOR_DIR" \
  AXON_PRIVATE_CONTROL="$STAGING_WORKTREE/infra/staging/private-editor/control.mjs" \
  AXON_RECEIPTS="$PRIVATE_OUTPUT_DIR" "$NODE_BIN/node" tests/private-delta/hosted.mjs --staging-test-broker
```

This invocation requires the same active deployment and valid scoped cookies. For a new broker revision, obtain the operator's verified immutable origin, receipt digest, broker commit, deployment-bound cookie files and matching control adapter afresh.
