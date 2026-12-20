# Axon browser engine preview

Install the exact preview tarball with `npm install --ignore-scripts ./axon-browser-engine-0.1.0-preview.1.tgz`. Copy the installed `asset-manifest.json` and `assets/` directory together to your static host, preserving filenames. Serve JavaScript as JavaScript and WASM as `application/wasm`. The asset manifest maps relative paths to hashes. Serve the workers on the same origin as your host application.

```ts
import { createAxonBrowserClient, type BrowserHttpSnapshotDescriptor } from '@axon/browser-engine';

async function querySnapshot(snapshot: BrowserHttpSnapshotDescriptor, workerUrl: URL) {
  const client = createAxonBrowserClient({ workerUrl });
  try {
    await client.openDeltaTable('events', snapshot);
    const result = await client.query('events', 'SELECT COUNT(*) FROM events');
    await client.dispose('events');
    return result.result.bytes;
  } finally {
    client.terminate();
  }
}
```

Pass `new URL(manifest.assets.coordinator.path, manifestUrl)` as `workerUrl`, where `manifestUrl` is the served URL of the asset manifest. The coordinator loads the sibling child, whose embedded wasm-bindgen glue loads the sibling WASM. The separate matched glue is also included. The manifest's WASM entry is for deployment and identity checks. A client bundle's `wasmUrl` metadata does not change initialization.

The host supplies the pinned snapshot descriptor and authorization for browser-readable object URLs. The SDK does not discover this snapshot from its raw table URI. It executes in the browser and does not provision native fallback. The preview is not a production deployment.

## Delta scan admission and footer reads

`openDeltaTable` accepts optional file statistics in the descriptor, but the SDK does not use them to exclude active files. A query can make additional Parquet footer range reads for files that descriptor statistics previously let it skip. Partition pruning is unchanged.

Admission is a separate effect. An otherwise over-budget scan can narrow the planned file set for a simple, unqualified signed-integer comparison against one table reference when validated footer bounds and strong object identity prove a file cannot match. If the evidence cannot narrow the scan enough, the SDK can reject a query that previously fit only because unchecked statistics excluded files. That includes unsupported query shapes, missing usable bounds, and weak or conflicting object identity. The admission check for `max_scan_bytes` compares the sum of planned file sizes with the configured limit, not the bytes spent reading footers. If the planned size exceeds that limit, the query returns `fallback_required` with a browser runtime constraint before requesting column payloads. Footer reads can already have happened. If neither the session nor the request sets a scan-byte limit, there is no rejection from this check. Other budgets still apply, and the SDK does not automatically run the query elsewhere.

## Positional SQL parameters

Both SDK overloads accept the same JSON array. Pass it as `client.query(name, sql, { parameters })` or as the top-level `parameters` field of `client.query(name, request, options)`. The JSON tags and values are case-sensitive.

```json
[{"type":"date32","value":"2024-02-29"},{"type":"utf8","value":"west"}]
```

For `WHERE event_day = $1 AND region = $2`, the first value binds an Arrow Date32 and the second binds a string. Dates require a valid Gregorian calendar day in exactly four-digit year, two-digit month and two-digit day form. Strings may be empty and are passed verbatim. Each slot is non-null. Omit the array or use `[]` for SQL with no placeholders.

Use contiguous positions from `$1` through `$N` in any order, including repeated references. Use placeholders where the SQL planner can infer the expected Date32 or string type, for example from a comparison with a typed column. Missing, unused, malformed, untyped or incompatible bindings reject the query with `AxonWorkerError`, `queryError.code === "invalid_request"` and `queryError.target === "browser_wasm"`. The refusal has no fallback reason. The client and opened table can serve the next request.

## Build and verify from the Axon checkout

Get the qualified prebuilt and release-evidence ZIPs from the same successful main CI run. Obtain their expected SHA-256 digests from GitHub's run artifacts API (`gh api repos/daxis-io/axon/actions/runs/$RUN_ID/artifacts`). The digests are required inputs because the release attestation hashes WASM, not the JS asset archive. The checkout must contain the attested Git commit. The producer reads the SDK and lockfiles directly from that commit, checks the archive digests and both forms of the WASM, and rewrites the three qualified asset URLs for relative hosting. After relocation it checks literal local module and asset references against the packaged siblings and prebuilt archive inventory. This check covers emitted paths in the qualified bundles. Computed runtime URLs are outside its scope. It uses Node, npm, Git, and unzip, with no Rust build.

```sh
node packages/browser-engine/pack.mjs "$PREBUILT_ZIP" "$PREBUILT_SHA256" \
  "$EVIDENCE_ZIP" "$EVIDENCE_SHA256" "$NEW_OUTPUT_DIR"
```

Generate the deterministic range fixture from the attested checkout. Pass all three browser names to qualify browser-owned local and public replay and the direct descriptor against the installed tarball. The release also requires the live S3 direct-descriptor smoke.

```sh
SDK_FIXTURE="$(mktemp -d)/fixture"
env -u AXON_S3_PERF_FIXTURE_BUCKET -u AXON_S3_PERF_FIXTURE_PREFIX -u AXON_LIVE_PUBLIC_S3_REGION \
  cargo shared run --locked -p axon-web-wasm --features fixture-generator \
    --bin generate-s3-perf-fixture -- "$SDK_FIXTURE"
TGZ="$NEW_OUTPUT_DIR/axon-browser-engine-0.1.0-preview.1.tgz"
AXON_SDK_LOCAL_FIXTURE_ROOT="$SDK_FIXTURE" node packages/browser-engine/verify.mjs "$TGZ" chromium firefox webkit
AXON_SDK_VERIFY_LIVE_S3=1 node packages/browser-engine/verify.mjs "$TGZ" chromium firefox webkit
```

The verifier needs public npm and S3 access and the selected Playwright 1.57.0 browsers (install with `npx --yes playwright@1.57.0 install chromium firefox webkit` if needed). A missing browser or failed assertion fails the run. The verifier prints the path to its fresh consumer directory outside the checkout. It installs without lifecycle scripts, typechecks and builds the consumer, and serves it under `/preview/` on loopback. Each passing browser writes a receipt with the tarball SHA-256, asset hashes, browser identity, range responses, query results, and refusals. Chromium writes `browser-receipt.json`, Firefox writes `browser-receipt-firefox.json`, and WebKit writes `browser-receipt-webkit.json`.

## Publishing

Publish only the exact tarball that `pack.mjs` built from the qualified archives and that `verify.mjs` then qualified. The source directory's `package.json` is `private: true`, and so is every tarball built with `--ci-dist`. npm refuses to publish either. Only the qualified-archive path removes `private` from the staged manifest.

Publish only when both conditions hold:

1. Both verifier invocations above exited 0 for this tarball in all three browsers. Retain the passing browser receipts from both runs.
2. The tarball SHA-256 equals the `sha256` in `$NEW_OUTPUT_DIR/pack-receipt.json` and the `sha256` in the `install-receipt.json` that `verify.mjs` wrote in the consumer directory it printed.

```sh
TGZ="$NEW_OUTPUT_DIR/axon-browser-engine-0.1.0-preview.1.tgz"
shasum -a 256 "$TGZ"
```

If the verifier exited nonzero or either digest differs, stop and do not publish. Otherwise publish:

```sh
npm publish "$TGZ" --access public --tag preview
```

The `preview` dist-tag keeps this prerelease off `latest`. Recent npm versions reject an untagged prerelease publish. The tag is passed on the command line rather than in `publishConfig`, so the packed manifest is unchanged. The qualified package is scoped, so its staged `publishConfig.access` is `public`, and `--access public` repeats it. The package defines no lifecycle scripts, so publishing the tarball uploads its bytes without rebuilding.
