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

The host supplies the pinned snapshot descriptor and authorization for browser-readable object URLs. The SDK does not discover this snapshot from its raw table URI. It executes in the browser and does not provision native fallback. The preview is not a registry release or a production deployment.

## Build and verify from the Axon checkout

Get the qualified prebuilt and release-evidence ZIPs from the same successful main CI run. Obtain their expected SHA-256 digests from GitHub's run artifacts API (`gh api repos/daxis-io/axon/actions/runs/$RUN_ID/artifacts`). The digests are required inputs because the release attestation hashes WASM, not the JS asset archive. The checkout must contain the attested Git commit. The producer reads the SDK and lockfiles directly from that commit, checks the archive digests and both forms of the WASM, and rewrites the three qualified asset URLs for relative hosting. After relocation it checks literal local module and asset references against the packaged siblings and prebuilt archive inventory. This check covers emitted paths in the qualified bundles. Computed runtime URLs are outside its scope. It uses Node, npm, Git, and unzip, with no Rust build.

```sh
node packages/browser-engine/pack.mjs "$PREBUILT_ZIP" "$PREBUILT_SHA256" \
  "$EVIDENCE_ZIP" "$EVIDENCE_SHA256" "$NEW_OUTPUT_DIR"
node packages/browser-engine/verify.mjs "$NEW_OUTPUT_DIR/axon-browser-engine-0.1.0-preview.1.tgz"
```

The verifier defaults to Chromium. To qualify all three browsers against one install and build, pass their names explicitly.

```sh
node packages/browser-engine/verify.mjs "$NEW_OUTPUT_DIR/axon-browser-engine-0.1.0-preview.1.tgz" chromium firefox webkit
```

The verifier needs public npm and S3 access and the selected Playwright 1.57.0 browsers (install with `npx --yes playwright@1.57.0 install chromium firefox webkit` if needed). A missing browser or failed assertion fails the run. The verifier prints the path to its fresh consumer directory outside the checkout. It installs without lifecycle scripts, typechecks and builds the consumer, and serves it under `/preview/` on loopback. Each passing browser writes a receipt with the tarball SHA-256, asset hashes, browser identity, range responses, query results, and refusals. Chromium writes `browser-receipt.json`, Firefox writes `browser-receipt-firefox.json`, and WebKit writes `browser-receipt-webkit.json`.
