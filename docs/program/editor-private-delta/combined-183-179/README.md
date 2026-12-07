# Combined private editor staging rehearsal

This rehearsal builds the union of #183 and #179. It enables the private connector in the production editor and uses the isolated Daxis staging project's same-origin `mock_broker` over the private synthetic #148 S3 fixture. The catalog trial uses the production Connect and Run controls. The deployed editor and the operator tools have distinct, publicly fetchable revisions.

| Source | Base | Head |
| --- | --- | --- |
| #174 | `0f96271f6cab1981dfdb41a1013d925fe7465791` | `80e37070d5ddecd011a083714bfcadd90b9dbc46` |
| #175 | `80e37070d5ddecd011a083714bfcadd90b9dbc46` | `0aa3812b0b2de252665e666a369714616044e88b` |
| #178 | `0aa3812b0b2de252665e666a369714616044e88b` | `ed80fa1bf11c378095f9ba5be4dfb819c4b2c20a` |
| #183 | `ed80fa1bf11c378095f9ba5be4dfb819c4b2c20a` | `51992f6d8a8e683f9893254b83addad61646d629` |
| #179 | `0aa3812b0b2de252665e666a369714616044e88b` | `c361766a560bb93c04436a5bcf319d97097ca71a` |

The candidate commit is `cdaefab1ea2a36c5450761193e3dafd47b1d8b85`. It has parents #183 and #179 in that order. Their merge base is #175. Both `git merge-tree --write-tree` and the candidate commit yield tree `2bad871da4833d32febabb0e2a9df0f2f62ad552`. The [source receipt](source.json) records the tree of every base and head. The deployed broker and verifier come from `882063d52744837c16571e862345bdf520a67d64`. The fixture and independent Arrow oracle come from `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`.

## Build identity

Vite rebuilt the connector-enabled production dist from the clean candidate checkout. It used the #175 default-reader JS/WASM inputs and the tracked #174 release facade package. All 55 files other than the runtime provenance file have the same bytes as the historical enabled dist. An initial build wrote a log inside the checkout and the clean-source gate rejected it. Moving the log outside the checkout and rebuilding produced the measured dist. Both build outputs were retained locally.

| Artifact | SHA-256 |
| --- | --- |
| Manifest of all 56 candidate files | `be949298aed73f1cbdfeb7aeb21e25d0188d505db14c9b48201f2d218d86b796` |
| Historical #175 manifest | `ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a` |
| Candidate `axon-runtime-build.json` | `19f4e92fd757169ff6ed46ca72e42d0bdc5852fcb1a228b68e34511c0e7ef78f` |
| `brokered-delta-worker-BiQdB0bO.js` | `943a564ba8082e3639a38912f6c5d195d6a86044e95c2b66f5f81cf70e08a3bb` |
| Facade bindgen JS | `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Facade WASM, 5,198,389 bytes on the wire | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` |
| Facade WASM, 38,730,156 bytes decoded | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` |

The historical pin and combined pin each accepted their own dist and rejected the other. The combined runner rejected the historical verification receipt. Selecting an unknown source SHA failed at import. The exact Vite command, retained Rust artifacts and manifest verification are in the [rerun instructions](rerun.md). The complete file digests are in the [build manifest](bundle-manifest.json).

## Deployment

The operator reused the existing AWS stack, S3 bucket, state table, Vercel project, OIDC role and operator identity. A separate owner-only directory holds this deployment's binding, journal, verification and session files. The first CLI attempt rejected a production-only domain flag before upload. The provider confirmed the original preview was the sole deployment. The operator settled the empty journal entry locally and used the preview target with the corrected public tool revision.

| Item | Observed identity |
| --- | --- |
| Project | `daxis-tech/axon-private-editor-staging` / `prj_gRVB3XOA2cm3WxMtl9v6Op9slfin` |
| Candidate preview | `dpl_XtRyrV4UtrxWMQ7g38Pe7dYnG2pv` |
| Protected origin | `https://axon-private-editor-staging-cr80eyqss-daxis-tech.vercel.app` |
| Earlier retained preview | `dpl_7kLMnYMoVroc1Zx8K5xBA3Yjaeve` |
| Stack | `axon-private-editor-stg-20261206t2024z` |
| Table | `axon_staging.analytics.orders` |

The verifier compared all 56 served files plus the root and Connect routes with the selected build. It checked provider metadata at both ends of verification, broker health, the immutable stack and bucket, the broker's grant root and the ten-object inventory. The fixture, broker and live bucket inventory digests were all `208a423f890e513687974f148738770bb0522799335a23fffb5f6656ea726f6a`. Anonymous S3 LIST and GET returned 403. An anonymous broker plan returned 401. The candidate and earlier preview were both READY in the pinned project, with zero aliases and no production target. [HTTP verification](verification.json) · [Provider observations](retained-previews.json)

HTTP receipt SHA-256 is `89b79c31995c61450f327470aa14ef28c56f8134e1af08da4988c78924f0acb2`. The direct verifier observed the facade with Brotli encoding and a Vercel `MISS`. Snapshot-scoped v6 listed only v6. Table-scoped v6 listed v6, v7 and v8, and the verifier checked the actual v7 and v8 commit bodies.

## Browser gate

The runner verifies all 58 served paths before opening the project session. It drives the deployed editor, captures the terminal Arrow IPC emitted by the private worker, decodes it with PyArrow and checks the fields, values and grid against the pinned independent oracle. The two-column result has nullable `id: int64` and `value: string_view`. It rejects four deliberately changed schemas.

| Run | Synthetic rows expected | IPC bytes | IPC SHA-256 |
| --- | --- | ---: | --- |
| v7 with approved renewal | `(4, value_4), (5, value_5)` | 712 | `2073e059014c218f174984fb593d103bd8010c12338927192a932fa054a6291e` |
| v7 with denied renewal | 0 visible rows, 0 IPC messages, 1 failed history entry | 0 | — |
| v7 recovery in the same editor | `(value_5)` | 456 | `2c5aea2445de17e74969cafe87ab07b4cba846c1825fe61bd560b141fea4ff12` |
| v6 pinned | `(4, value_4)` | 712 | `2a5ee489b5ea297931c49f439c95e385c01819126d6f1e497b7b4ffbe71c3de9` |

Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 each matched the three IPC digests above. On approval the broker correlated a typed generation-one expiry with an exact range retry using generation two. On denial each engine recorded one failed history entry. The recovery query succeeded and the v6 reconnect displayed zero stale v7 rows. Per-browser receipts and per-phase broker and S3 counts are in the [redacted hosted summary](hosted.json), SHA-256 `c7d3137045913fa9bfaaf0c27042d805f3bf1c526c570905e81bd76077573931`.

All three engines observed six facade responses carrying HTTP 200, Brotli encoding and `x-vercel-cache: HIT`. Chromium worker Resource Timing reported 5,198,689 transfer bytes on Connect and zero with `deliveryType: cache` in the five later phases. Firefox reported the same transfer sizes with no delivery type. WebKit reported zero for transfer, encoded and decoded sizes in every phase, including Connect, so its timing does not resolve local cache reuse. CDN request totals and isolated WASM compilation time were unmeasured. The three engines each recorded 18 broker requests and 17 upstream S3 requests for the approved Run.

## Independent checks

The local MinIO rehearsal used the newly built dist in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0. Each engine passed the v7 approved, denied and recovery Runs, and v6 Connect and Run. The verifier decoded the worker's Arrow IPC and checked the displayed rows. The loopback server served the full WASM body in all six phases to Chromium and WebKit and at initial Connect to Firefox. [Loopback receipt summary](loopback.json)

The candidate offline Node run collected 61 cases across the staging tests and the hosted-authority and UC-read test files. It passed 60 and skipped the optional local UC integration case. The operator changes also passed the historical authority tests, the combined pin and cookie cases, and direct positive and negative checks against both dist directories.

```sh
# From the clean candidate root
node --test infra/staging/private-editor/test/*.test.mjs apps/axon-web/tests/private-delta/{hosted-authority,uc-read}.test.mjs
# From the operator root
node --test apps/axon-web/tests/private-delta/hosted-authority.test.mjs
AXON_STAGING_BUILD_SOURCE=cdaefab1ea2a36c5450761193e3dafd47b1d8b85 node --test --test-name-pattern='operator pin|unverified|cookie' apps/axon-web/tests/private-delta/hosted-authority.test.mjs
```

At the time of rehearsal, main was `ce014604fcdd717f2a8bc001ec568478e17ad0c8`, tree `2065547e504160d593d3fcda4e22dc34f60f23eb`. Its editor, query service and browser SDK inputs differ from this candidate. The actual integration tree must be compared after landing. The [comparison commands](rerun.md#compare-the-eventual-integration) report differences and fail on a changed tree.
