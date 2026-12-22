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

## Local Arrow IPC tables

Register a stream you already hold on the browser client and query the registered name.

```ts
const table = await client.registerArrowIpcTable("local_results", streamBytes);
try {
  const result = await client.query(
    "local_results",
    "SELECT * FROM local_results",
  );
  // result.result.bytes is an Arrow IPC stream. The table can serve more queries.
} finally {
  await client.dispose(table.name);
}
```

The caller selects and authorizes the bytes. Axon copies the supplied `Uint8Array` view for transfer and checks the stream before registration. The caller retains its original buffer. Queries read the named table in the client's worker session and use the regular browser SQL result API. After the worker assets are loaded, the table requires no network access or server fallback. Use SQL shorthand so the SDK supplies its local table identity.

The client returned by `createAxonBrowserClient` implements `AxonBrowserClientWithLocalArrowIpc`. Registration accepts the optional `requestId`. The packaged coordinator gives a registration 120 seconds from receipt, including time in the child queue. If the child cannot settle it, the coordinator rejects the request with a session invalidation error and releases its in-flight allowance. Reimport the bytes into the replacement session before querying. `cancelQuery` applies to SQL queries. An injected worker must implement the registration command and settle it through a response or worker error.

Supply a complete, little-endian Arrow IPC **stream** with one schema and an explicit end-of-stream marker. Supported columns are flat Null, Boolean, signed and unsigned integers of 8, 16, 32, or 64 bits, Float32, Float64, Decimal128, Date32, UTF-8, binary, and their large-offset UTF-8 and binary variants. Decimal128 precision is 1–38, and scale is −128 through the declared precision. Decimal128 and Date32 keep their Arrow types and values. Column names must be unique and nonempty. The subset excludes IPC files, compression, dictionaries, nested and view types, and custom schema or field metadata.

Table names use 1–63 lowercase ASCII letters, digits, or underscores and begin with a letter or underscore. An open table name, including a name that resolves to the same DataFusion table, must be disposed before reuse. Invalid imports leave existing tables intact.

| Limit                                                        |                       Maximum |
| ------------------------------------------------------------ | ----------------------------: |
| Stream bytes per registration and in flight per worker       |                         8 MiB |
| Rows per table                                               |                     1,000,000 |
| Columns and batches per table                                | 256 columns and 1,024 batches |
| Metadata per IPC message                                     |                         1 MiB |
| Accounted retained memory per table                          |                        32 MiB |
| Accounted retained memory across local tables in the session |                        64 MiB |
| Local tables per session                                     |                            32 |

Registration returns `row_count`, `batch_count`, `input_bytes`, and `retained_bytes` with the name. Retained bytes include schema, batches and Arrow array memory. Shared backing buffers can be counted more than once. Disposal releases the table's buffers and restores its session allowance. Other clients have their own sessions. Worker termination or session invalidation releases all local tables, so a new session needs a fresh import.

The local tables' 64 MiB allowance is separate from the 64 MiB snapshot cache in the packaged worker. Together they can account for up to 128 MiB of retained session data. In-flight input, decoding, query operators and result buffers have their own limits and can add to total worker memory.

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

The verifier needs public npm access and the selected Playwright 1.61.0 browsers (install with `npx --yes playwright@1.61.0 install chromium firefox webkit` if needed). The explicit live smoke also needs public S3 access. A missing browser or failed assertion fails the run. The verifier prints the path to its fresh consumer directory under the system temporary directory. It installs without lifecycle scripts, typechecks and builds the consumer, and serves it under `/preview/` on loopback. Each passing browser writes a receipt with the tarball SHA-256, asset hashes, browser identity, range responses, query results, and refusals. Chromium writes `browser-receipt.json`, Firefox writes `browser-receipt-firefox.json`, and WebKit writes `browser-receipt-webkit.json`.

### CI preview failure replay

CI verifies the exact clean build's installed SDK on loopback in Chromium, Firefox, and WebKit. The operator runs the explicit live S3 command above. After a preview verification failure, CI retains a separate encrypted artifact for seven days when `AXON_SDK_DIAGNOSTICS_RECIPIENT_CERT` contains the operator's PEM-encoded RSA X.509 public certificate. Keep the matching private key outside GitHub Actions. The bundle includes the files available when verification stopped, up to 64 MiB of inputs. The pack receipt records the exact tarball digest and build provenance. The fixture manifest, provenance, and object checksums identify the generated data. The stage log identifies the Actions run with the full verifier output, and the install and completed browser receipts record identities checked before the failure.

Download `browser-engine-ci-preview-failure-<attempt>` from the failed run and decrypt it with OpenSSL 3 using the matching certificate and private key. Extract into a fresh directory after decryption succeeds.

```sh
openssl cms -decrypt -binary -inform DER -in sdk-preview-failure.tar.gz.cms \
  -recip "$CERT_PEM" -inkey "$KEY_PEM" -out sdk-preview-failure.tar.gz && \
  tar -xzf sdk-preview-failure.tar.gz
```

Check out the recorded commit, check the retained tarball against `pack-receipt.json`, and run the fixture generator above with that checkout's pinned toolchain. If generation settings were overridden, use the values in `s3-perf-provenance.json` for the corresponding `AXON_S3_PERF_FIXTURE_*` variables. Compare the regenerated manifest and provenance with the retained copies and run `sha256sum -c` against the retained object list from the regenerated fixture root. Set `TGZ` to the retained tarball and replay with the original CI identity check enabled.

```sh
env -u AXON_SDK_VERIFY_LIVE_S3 AXON_CI_BUILD_COMMIT="$COMMIT" \
  AXON_SDK_LOCAL_FIXTURE_ROOT="$SDK_FIXTURE" \
  node packages/browser-engine/verify.mjs "$TGZ" chromium firefox webkit
```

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
