# Hosted private-reader rehearsal on ce01460

The production editor opened exact versions 7 and 6 of `axon_staging.analytics.orders` through Connect and Run on the protected staging preview. The test used the reviewed same-origin `mock_broker`, a deployment-bound signed-in session and the existing private synthetic S3 fixture.

## Source and build

| Identity | Commit | Git tree |
| --- | --- | --- |
| Main input | `ce014604fcdd717f2a8bc001ec568478e17ad0c8` | `2065547e504160d593d3fcda4e22dc34f60f23eb` |
| #183 after #189 | `274db6767dc4bda4db7a3643e93faebc1a7a95c1` | `1a724c23242daad8558fa89743400a5b65b06132` |
| Local integration, parents main and #183 | `5f550a42dc8f20295c504dc3f38d81eaaf2fcc12` | `f309ee758b02153ca9f5681d6216f17b0c6948d4` |
| Staging tools and broker | `39752e8b3748fc4f1526d24ebed4a9379bc3ced7` | `c738d4f97995341f76dda5faa5ca03d9c2d9ba9a` |

The merge base was `2adfbbf397fd94f65450d1a85c59efe714963872`. Git merged the full trees without conflicts or manual resolutions. #183 already contains #165, #170, #174, #175, #178, #179 and #189. The result changes 126 paths against main and 284 against #183. The qualification PR uses #183 as its base and adds one accepted build pin and this evidence. Its branch carries the reviewed staging broker and runner. The integration commit can be recreated locally from its two public parents. [All base, head and tree pins](source.json) · [Exact rerun commands](rerun.md)

Vite built the connector-enabled editor from the clean integration commit. Main and the integration have identical default-reader Rust sources, workspace locks and toolchain. The build used the four generated wasm-bindgen files from main CI run 47727625735, artifact 16020398163, and the tracked #174 private facade archive. The size-report job and the release-prebuilt job each compiled a default WASM at the same main SHA. The measured dist contains the size-report job's matching glue and WASM pair. The prebuilt job's WASM SHA-256 was `d01c8ea584d0aff6ab5b778094f371398ea11f6ce7894274b5d98e5cf83a6a5b`. [CI run](https://github.com/daxis-io/axon/actions/runs/47727625735) · [Input hashes](source.json)

| Measured output | SHA-256 |
| --- | --- |
| Full 56-file manifest | `0dc1a6baa4a08171c58e92acc30f3c3afb49d507804da964edc988f1b54c2ece` |
| Default reader WASM | `7c98bd02883b8d398fac211942b8b0ac1f091e84f325612e2445b2f809b5ff14` |
| Private worker | `943a564ba8082e3639a38912f6c5d195d6a86044e95c2b66f5f81cf70e08a3bb` |
| Private facade JS | `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Private facade WASM, Brotli wire body | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` |
| Private facade WASM, decoded | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` |

The #189 archive measured candidate `cdaefab1ea2a36c5450761193e3dafd47b1d8b85`. Comparing the two manifests gives 39 byte-identical files at the same paths, 15 replaced hashed paths and two changed files at stable paths (`index.html` and runtime provenance). Both build pins rejected the other's dist. [Fresh file manifest](bundle-manifest.json) · [Archived #189 trial](../combined-183-179/README.md)

## Served deployment

The new preview is `dpl_9vBUjYHVVVBJ5g5D6r7berNZQcoB` in `daxis-tech/axon-private-editor-staging`, project `prj_gRVB3XOA2cm3WxMtl9v6Op9slfin`. Direct HTTP verification matched all 56 files plus the root and Connect routes, checked the provider identity at both ends, and matched all ten live objects against the pinned fixture and broker inventory. Anonymous S3 LIST and GET each returned 403. An unsigned broker plan behind deployment protection returned 401. The hosted runner rechecked the 58 paths before using the signed-in project session. The protected preview, provider observations and redacted verifier receipt are linked below.

[Protected preview](https://axon-private-editor-staging-ke4b8y99m-daxis-tech.vercel.app) · [Served-byte verification](verification.json) · [Retained previews](previews.json)

## Browser results

| Signed-in editor action | Observed result |
| --- | --- |
| Connect and Run at v7, approved renewal | The generation-one grant expired. The same range succeeded with generation two. The query returned `(4, value_4)` and `(5, value_5)`. |
| Run at v7, denied renewal | Zero visible rows, zero Arrow IPC messages and one failed history entry. |
| Run again in the same editor | The recovery projection returned `value_5` in one Arrow row. |
| Reconnect and Run at v6 | Zero stale v7 rows on reconnect. The query returned only `(4, value_4)`. |

Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 each exercised the six phases. PyArrow 22.0.0 decoded the actual terminal worker IPC and checked schema and values against the #148 checkpoint and independent oracle. The editor grid agreed. Each engine rejected the four altered schemas. The hosted summary records the IPC digests, broker decisions, storage request counts and raw receipt hashes. The local MinIO rehearsal used the same built dist. [Hosted browser receipts](hosted.json) · [Local browser receipts](loopback.json)

The production-bundle Playwright suite passed all four cases, including a bundled query in each browser. The staging, hosted-authority and UC-read Node suites passed 60 of 61 collected cases and skipped the optional local UC service case. The live authority exercised here was the staging test broker. Production deployment and live Unity Catalog or Delta Sharing entitlement qualification are outside this result.
