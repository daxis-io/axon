# Local scale qualification of the opt-in private Delta editor

Chromium 143.0.7499.4, Firefox 144.0.2, and WebKit 26.0 passed the production editor's Connect → Run flow against the repository's first-party test broker and disposable loopback MinIO. The revised gate reran all three browsers against the same fixture and matched the Arrow digests and hop totals from the original matrix. The larger run exercised 65,536 active rows in eight files with 32 Parquet row groups at v7. It returned two selective rows and one full-scan aggregate row.

## Inputs

| Input | Retained identity |
| --- | --- |
| Branch base | `1f49645f0b7f7d6f264b44a698271128a05b5ac1` |
| Clean scale harness commit | `c021ffd3d4f7a1b06050c932d2f9491143218d5e` |
| Clean CPU harness commit | `90bc5c129ac14aea8bd50a5a804e2ed73d66754f` |
| Opt-in editor source | `93e6740f629ffc741b51283db1b25cdc9b019d79` |
| #209 merge | `c98eca3fc1382395d7cf3cdc521a4b38b09e0f80` |
| Editor ZIP and 56-file manifest SHA-256 | `86df9069e255bf0826944dc99a39189653d934b789873491612d85e014da8256` / `e447d4f6ec2a7d92ff346df48b2dd6cde4f37768eb54368258f09c2686f43fba` |
| Brotli facade | 5,199,934 bytes, SHA-256 `0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e` |
| Decoded facade | 38,772,447 bytes, SHA-256 `3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019` |
| Bindgen JS | SHA-256 `7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f` |
| Fixture scaffold | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Generated object manifest and oracle SHA-256 | `99400e828023cf241f4b79eb308ea4c989284937f56e72c2deeb6831448886e4` / `2e6b10aeb9820d98c667f39652de0faeb261d63c268201fcab1e1e6bdcb65069` |
| Local tools | macOS 26.6 arm64, Node 25.4.0, Playwright 1.57.0, uv 0.9.7 with Python 3.11 and PyArrow 22.0.0, MinIO RELEASE.2025-10-15T17-29-55Z |

The [production candidate ZIP](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16557508256) passed byte-for-byte verification against the [retained manifest](../checksum-package-93e6740/bundle-manifest.json). The app, build configuration, crates, and WASM package inputs at the requested base matched the build source. The runner checks that same source scope at the harness commit and verifies the served Brotli body's length and digest. Independently hashing both the decoded editor asset and the raw member of the [checksum qualification ZIP](https://github.com/daxis-io/axon/actions/runs/48846212903/artifacts/16556843376) matched the main facade digest. The browser trials used the downloaded build as shipped.

## Correctness and cost

The generator reuses the V2 Parquet checkpoint schema, metadata and sidecar layout from the five-row fixture. It writes nine deterministic 8,192-row files of four 2,048-row groups each, totaling 17,372,316 data bytes on disk. V5 references eight files via the sidecar. V6 removes the eighth file and v7 adds a distinct ninth file. The generated log contains only the v5 checkpoint and sidecar and the v6 and v7 JSON commits. It preserves the scaffold's checkpoint-plus-tail layout without pre-v5 commit JSON or a `_last_checkpoint` hint. V7 has 15,442,088 active data bytes. The tests verify MinIO returns HTTP 403 for anonymous listing and reading and the broker returns HTTP 401 for an anonymous plan. A separate authenticated v6 table-scope probe reads and hashes the v7 commit. The measured v6 Connect and Run each list both commits, read the V2 checkpoint and sidecar and fetch v6 without reading v7 or its new data file.

The v7 selective query returns IDs 57,343 and 65,536. The v6 repin returns only 57,343 and clears prior grid rows. The generator and expected-result oracle share the row ID ranges and SHAKE-256 payload specification. The oracle derives the expected schema and rows from that specification using the phase and exact version. Its only input from the reader is the Arrow stream being checked. It reads no Delta log or Parquet data and derives no expected values or types from the captured stream. PyArrow checks field names, order, physical types, nullability, and all captured rows. It rejects a renamed field and a wrong value encoded as valid Arrow. The full-scan SQL counts rows and sums both the IDs and the lengths of the payload strings, yielding `(65536, 2214559744, 14614528)`. The last number counts logical string characters. The Arrow output is 968 bytes.

All three engines saw an expired generation-one data range after an earlier successful data range. Approval issued generation two and replayed the same half-open range at HTTP 206. Denial returned HTTP 403 for the replacement plan and yielded zero Arrow messages and zero grid rows. Recovery returned the v7-only row in the same editor session. The receipt includes request IDs for the disposable executions and omits cookies, grant IDs, credentials, URL queries and headers carrying secrets.

### Chromium measurements

The following data comes from the serial browser matrix. Firefox and WebKit agreed on broker and MinIO request and body counts. The static origin served eight Brotli module responses each to Chromium and WebKit and one to Firefox. Those are observed HTTP responses. The receipts record browser-specific static request counts and bodies.

| Phase | Static requests / response B | Broker requests / request B / response B | MinIO requests / response B | Pre-footer data B | Arrow B |
| --- | ---: | ---: | ---: | ---: | ---: |
| Cold Connect v7 | 14 / 5,445,502 | 6 / 83 / 53,150 | 6 / 54,067 | 0 | — |
| Selective v7 | 7 / 5,248,076 | 32 / 339 / 1,040,652 | 32 / 1,040,785 | 963,642 | 1,160 |
| Full scan v7 | 3 / 5,213,360 | 62 / 339 / 15,495,990 | 62 / 15,496,123 | 15,418,980 | 968 |
| Approved renewal | 3 / 5,213,360 | 34 / 398 / 1,041,115 | 32 / 1,040,785 | 963,642 | 1,160 |
| Denied renewal | 3 / 5,213,360 | 10 / 174 / 53,298 | 8 / 54,075 | 0 | 0 |
| Recovery | 3 / 5,213,360 | 31 / 339 / 558,814 | 31 / 558,947 | 481,804 | 648 |
| Reconnect v6 | 3 / 5,213,360 | 5 / 83 / 52,860 | 5 / 53,777 | 0 | — |
| Selective v6 | 3 / 5,213,360 | 27 / 307 / 555,624 | 27 / 555,855 | 481,838 | 968 |

Static origin and MinIO requests carried zero body bytes. The broker records HTTP body lengths, including error payloads and data responses, and MinIO records S3 list pages, HEAD and ranged GETs. The gate checks the MinIO range response's encoded key and status and checks that its size equals the range width and broker body length. Static counts include as-served content encoding. Pre-footer bytes count the portions of Parquet range bodies before the fixture's footer boundary. The scan gate independently expects exactly 15,418,980 bytes, the sum of `footerStart - 4` over the eight v7 files from the generated layout. It checks each file's successful ranges cover `[4, footerStart)` contiguously. Offset 4 skips the leading Parquet magic marker. A short read or a duplicate range that masks a gap fails the gate. This physical range count includes Parquet-encoded columns and page metadata. The SQL `value_chars` result remains an analytic oracle. Both v7 queries touched every active file's footer, and the selective query read pre-footer bytes from two files versus eight for the scan. Totals omit TCP/TLS, HTTP headers, fixture setup and preflight requests. Hop counts describe the same bytes at different boundaries. The denied run read one eight-byte Parquet trailer before forcing expiry. The browser context aborted external HTTP(S) requests in the scale flow, including the production stylesheet's font request.

| Phase | Worker result, ms | UI observed, ms | Peak sampled Chromium RSS, KiB |
| --- | ---: | ---: | ---: |
| Cold Connect v7 | — | 1,359 | 518,128 |
| Selective v7 | 471 | 886 | 579,872 |
| Full scan v7 | 728 | 906 | 656,864 |
| Approved renewal | 4,622 | 4,884 | 670,960 |
| Denied renewal | — | 4,883 | 670,592 |
| Recovery | 352 | 369 | 686,256 |
| Reconnect v6 | — | 1,207 | 763,696 |
| Selective v6 | 337 | 371 | 705,104 |

The cold Connect timer uses Node's clock from before navigation to `/connect` through observed workspace activation and the v7 pin. It includes Test connection, Discover tables, and Connect catalog. The reconnect timer starts before the in-editor reconnect checks and ends after Playwright observes the v6 pin and cleared grid. Run timing uses the page clock from the trusted Run click to either the worker Arrow message or Playwright's observation of the terminal result and expected grid row count. For denial it measures until the failed state and empty grid have been observed. UI times include polling and driver observation overhead. The HTTP phase buckets cover requests while the driver labels each phase, including page and asset setup. The private worker returns one buffered result, so a separate first-batch timestamp is unavailable. Renewal timings include the broker's intentional expiry wait. These are local elapsed samples with no matched performance baseline.

For memory, the driver samples `ps -ax -o pid=,ppid=,rss=` about every 50 ms when available, with one request in flight. It sums resident KiB over the Playwright-launched Chromium root and its descendant processes at each usable sample and keeps the observed maximum per phase. Each peak included four processes. Samples span the phase, including UI checks, and capture a point-in-time process tree. Shared resident pages can be counted in multiple processes and transients between samples can be missed. The RSS figures include browser and renderer overhead. JS heap usage, live WASM linear memory, and Firefox/WebKit memory were unavailable in this gate. The module byte sizes above describe artifacts.

## CPU-bound Cancel on the checksum pin

The [existing CPU witness](../cpu-cancellation/README.md) used the original small fixture and the same checksum-fixed production bundle. Its receipts are from harness `90bc5c129ac14aea8bd50a5a804e2ed73d66754f`. The scale coverage revision left the CPU probe and its execution path unchanged, so this PR replays those receipts. All three engines reached the cancellation witness and emitted one editor cancelled terminal with zero result messages delivered to the page's Worker listener and zero cancelled grid rows. Each recovered with a fresh authorized Run. The completed control returned `(1200000, 720215400000)`.

| Browser | Witness delivery to Cancel, ms | Cancel to editor terminal, ms | Click command to Playwright worker-close notice, ms | Post-click worker probe events |
| --- | ---: | ---: | ---: | --- |
| Chromium | 19.8 | 0.8 | 188.6 | Return marker at RNG count 293 and 712-byte `worker-result` marker |
| Firefox | 30 | 2 | 47.4 | Return and result markers unobserved |
| WebKit | 28 | 1 | 25.6 | Return and result markers unobserved |

In the normal Chromium receipt, the page-side wrapper recorded the terminate call 0.2 ms after the trusted Cancel click, just before forwarding to native `Worker.terminate()`. The editor lifecycle published its cancelled terminal at 0.8 ms. That measures the editor's state transition. About 172 ms after the click, the page received the worker's post-Wasm return marker and `worker-result` marker over the probe's BroadcastChannel. The worker wrapper queues the return marker as a microtask during the Wasm RNG call, so it can run after that synchronous activation unwinds. It emits the result marker inside its `postMessage` wrapper before forwarding the call. A separate page-side Worker message listener recorded zero Arrow result deliveries, and the grid stayed empty. The receipt leaves the browser's internal stop mechanism and exact stop time undetermined. [CPU probe and listeners](../../../../apps/axon-web/tests/private-delta/cpu-cancellation.mjs)

The Chromium negative control bypassed native worker termination in the wrapper and recorded one 712-byte Worker message 158.3 ms after the click. The gate exited 1 at `CPU_LATE_IPC`. The CPU gate qualifies the cancelled result's isolation and recovery for this workload.

## Reproduce locally

Use a clean checkout at this PR, Node 25.4.0, uv, Python 3.11 and MinIO on PATH. Use a new proof directory and an empty `apps/axon-web/dist`. The commands download GitHub qualification artifacts and browser binaries. Runtime storage and authorization use disposable local services and generated credentials.

```bash
(
set -e
proof="$PWD/.proof/editor-private/scale-review"
mkdir -p "$proof"
gh api repos/daxis-io/axon/actions/artifacts/16557508256/zip > "$proof/editor.zip"
gh api repos/daxis-io/axon/actions/artifacts/16556843376/zip > "$proof/checksum.zip"
(
  cd "$proof"
  shasum -a 256 -c <<'HASHES'
86df9069e255bf0826944dc99a39189653d934b789873491612d85e014da8256  editor.zip
8340924ebaab13e7e5570cf0439f0305f5a8398728f92e73ff6e069e17d2c347  checksum.zip
HASHES
)
unzip -q "$proof/editor.zip" -d apps/axon-web/dist
unzip -p "$proof/checksum.zip" pkg/proof_bg.wasm | shasum -a 256
unzip -p "$proof/checksum.zip" pkg/proof_bg.wasm.br | shasum -a 256
unzip -p "$proof/checksum.zip" pkg/proof.js | shasum -a 256

cd apps/axon-web
npm ci
export PLAYWRIGHT_BROWSERS_PATH="$proof/browsers"
export AXON_STAGING_BUILD_SOURCE=93e6740f629ffc741b51283db1b25cdc9b019d79
npm exec -- playwright install chromium firefox webkit
AXON_RECEIPTS="$proof/scale" npm run test:browser:private-delta -- --scale
for engine in chromium firefox webkit; do
  AXON_RECEIPTS="$proof/cpu" npm run test:browser:private-delta -- --cpu-cancellation "$engine"
done
negative_exit=0
AXON_RECEIPTS="$proof/cpu" npm run test:browser:private-delta -- --cpu-cancellation chromium --without-worker-termination \
  > "$proof/cpu/negative.log" 2>&1 || negative_exit=$?
test "$negative_exit" -eq 1 &&
  rg -F 'CPU_LATE_IPC: cancelled worker must not deliver IPC' "$proof/cpu/negative.log" &&
  test -s "$proof/cpu/chromium-without-terminate.json"
)
```

Append `chromium` after `--scale` for the Chromium-only cost and correctness trial. If the GitHub artifacts expire, a locally retained ZIP with the same digest supplies the same build. The gate compares every candidate file with the committed manifest before opening a browser. A fresh CPU run records its own checkout SHA.

## Independent review contract

Check that the diff from `1f49645f0b7f7d6f264b44a698271128a05b5ac1` stays within the private-Delta test and evidence directories. Verify the ZIP and facade members, then replay the committed receipts using the commands below. From a live rerun, require matching fixture and oracle identities, V2 checkpoint and sidecar reads, both visible commits at v6, zero v7 range access during the v6 execution, the same Arrow rows and schema, exact pre-footer range coverage, and the recorded renewal and recovery decisions. Check that RSS comes from the launched Chromium process tree and that the reports use observed HTTP body bytes. Static requests, elapsed times, and RSS samples can vary across reruns. To review cancellation, match the CPU witness and range-body evidence, require a clean cancelled terminal with no late publication and successful recovery, and confirm the negative control fails for late IPC.

Run from the worktree root after `npm ci` in `apps/axon-web`. The replay recomputes phase cost totals and exact scan coverage from the request records and fixture layout, checks bounded Arrow captures and the wrong-snapshot control, and verifies the four CPU receipts.

```bash
(
set -e
scale_gate=c021ffd3d4f7a1b06050c932d2f9491143218d5e
cpu_gate=90bc5c129ac14aea8bd50a5a804e2ed73d66754f
evidence=docs/program/editor-private-delta/local-scale
git diff --exit-code "$scale_gate" HEAD -- . ":(exclude)$evidence/**"
(cd "$evidence" && shasum -a 256 -c SHA256SUMS)
cd apps/axon-web
node --input-type=module - "$scale_gate" "$cpu_gate" "../../$evidence" <<'JS'
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { phaseCosts, verifyFullScanCoverage } from './tests/private-delta/scale-costs.mjs';
import { verifyCpuEvidence } from './tests/private-delta/cpu-cancellation.mjs';
import { verifyRenewal } from './tests/private-delta/staging-evidence.mjs';

const [scaleGate, cpuGate, evidence] = process.argv.slice(2);
const read = (file) => JSON.parse(readFileSync(`${evidence}/${file}.json`));
const wasm = '3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019';
const bundle = 'e447d4f6ec2a7d92ff346df48b2dd6cde4f37768eb54368258f09c2686f43fba';
const fixture = '99400e828023cf241f4b79eb308ea4c989284937f56e72c2deeb6831448886e4';
const oracle = '2e6b10aeb9820d98c667f39652de0faeb261d63c268201fcab1e1e6bdcb65069';
const checker = ['run', '--python', '3.11', '--with', 'pyarrow==22.0.0', 'python', '-B',
  'tests/private-delta/scale_fixture.py'];
for (const engine of ['chromium', 'firefox', 'webkit']) {
  const r = read(`receipts/${engine}`);
  assert.equal(r.harnessCommit, scaleGate);
  assert.equal(r.wasmSha256, wasm);
  assert.equal(r.bundleSha256, bundle);
  assert.equal(r.fixture.manifestSha256, fixture);
  assert.equal(createHash('sha256').update(JSON.stringify(r.fixture.manifest)).digest('hex'), fixture);
  assert.equal(r.oracleSha256, oracle);
  assert.deepEqual(r.anonymousStorageStatus, [403, 403]);
  assert.equal(r.anonymousBrokerStatus, 401);
  assert.deepEqual(r.v6TableScopeReadableCommits.map(({version}) => version), [7]);
  for (const [phase, costs] of Object.entries(r.totals)) {
    const ops = r.operations.filter((op) => op.phase === phase);
    const assets = r.resources.filter((asset) => asset.phase === phase);
    assert.deepEqual(phaseCosts(ops, assets, r.observations[phase], r.fixture.data), costs);
    if (phase === 'scan') verifyFullScanCoverage(ops, r.fixture, costs.preFooterResponseBytes);
    if (phase === 'approved' || phase === 'denied') verifyRenewal(ops, phase);
    if (phase.startsWith('before')) {
      assert(ops.every((op) => op.snapshotVersion === 6));
      assert(ops.some((op) => op.listedCommits?.includes(7)));
      assert(ops.every((op) => !op.path?.endsWith('00000000000000000007.json')));
      assert(ops.every((op) => !op.storageRequests?.some(
        (req) => req.method === 'GET' && req.encodedPath.endsWith('/00000000000000000007.json'),
      )));
    }
  }
  assert.equal(r.observations.denied.publishedRows, 0);
  assert.equal(r.observations.denied.ipcMessages, 0);
  for (const phase of ['selective', 'scan', 'approved', 'recovery', 'before']) {
    const ipc = readFileSync(`${evidence}/receipts/${engine}-${phase}.arrow`).toString('base64');
    const version = phase === 'before' ? 6 : 7;
    const output = execFileSync('uv', checker, { input: JSON.stringify({version, phase, ipc}) });
    assert.deepEqual(JSON.parse(output), r.observations[phase].ipc);
    if (phase === 'before') {
      const wrongPin = spawnSync('uv', checker, {
        input: JSON.stringify({version: 7, phase, ipc}), encoding: 'utf8',
      });
      assert.equal(wrongPin.status, 1);
      assert.match(wrongPin.stderr, /Run IPC values differ/);
    }
  }
  console.log(engine, 'scale receipt and five IPC captures verified');
}

for (const name of ['chromium', 'firefox', 'webkit', 'chromium-without-terminate']) {
  const r = read(`receipts/cpu-${name}`);
  assert.equal(r.harnessCommit, cpuGate);
  assert.equal(r.wasmSha256, wasm);
  assert.equal(r.bundleSha256, bundle);
  assert.equal(r.bundleFiles, 56);
  assert.equal(r.mode, name.endsWith('without-terminate') ? 'without-worker-termination' : 'normal');
  verifyCpuEvidence(r);
  console.log(name, 'CPU receipt verified');
}
JS
)
```

## Verification

The browser matrix ran with the pinned `AXON_STAGING_BUILD_SOURCE` and the commands above. It passed three browser flows, each with two Connect operations, five successful Runs and one denied Run. The original matrix and its Chromium repeat remain in the local proof directory. The [original committed receipts](https://github.com/daxis-io/axon/tree/6fc0355b977b88aa0ab89e579463be00ccdd7e16/docs/program/editor-private-delta/local-scale/receipts) used harness `90bc5c129ac14aea8bd50a5a804e2ed73d66754f`. The CPU gate passed three browser flows at that harness, each with a completed control, one cancelled Run and one recovery. The Chromium negative invocation failed at the expected late-IPC assertion. The revised replay verifies the original CPU receipts under their original harness identity.

The original five-row Chromium flow passed. The Node file set passed 14 collected cases. Vitest passed 704 collected cases across all 76 files in the configured web unit suite. For the typecheck and unit suite, the generated default bindings came from the same source revision's [CI size-report ZIP](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16559670769), SHA-256 `ef8be4b8addf6626a40c40f8673b2cd892bb6127f4681af3d8d4e74d0c2d9170`. The default bindings support the source checks and are separate from the facade served by the browser gate. The first revised `npm test` run timed out on one existing loopback case in `src/deployment-verification.test.ts`. A standalone `npm exec -- vitest run src/deployment-verification.test.ts` passed all eight cases, followed by the passing full rerun.

Run from `apps/axon-web` after downloading the candidate and browsers as above. Fetch and extract the default bindings if `src/wasm` is absent.

```bash
(
set -e
proof="$(cd ../.. && pwd)/.proof/editor-private/scale-review"
export PLAYWRIGHT_BROWSERS_PATH="$proof/browsers"
export AXON_STAGING_BUILD_SOURCE=93e6740f629ffc741b51283db1b25cdc9b019d79
if [ ! -d src/wasm ]; then
  gh api repos/daxis-io/axon/actions/artifacts/16559670769/zip > "$proof/default-size.zip"
  printf '%s  %s\n' ef8be4b8addf6626a40c40f8673b2cd892bb6127f4681af3d8d4e74d0c2d9170 \
    "$proof/default-size.zip" | shasum -a 256 -c -
  mkdir -p src/wasm
  unzip -qj "$proof/default-size.zip" \
    axon-web-wasm/axon_web_wasm.js axon-web-wasm/axon_web_wasm.d.ts \
    axon-web-wasm/axon_web_wasm_bg.wasm axon-web-wasm/axon_web_wasm_bg.wasm.d.ts -d src/wasm
fi
AXON_RECEIPTS="$proof/small" npm run test:browser:private-delta -- chromium
npm run lint
npm exec -- tsc --noEmit
npm exec -- prettier --check tests/private-delta/{broker,editor,editor-flow,scale-costs,scale-costs.test}.mjs
node --test tests/private-delta/{hosted-authority,package-contract,scale-costs}.test.mjs
npm test
)
```

The first diagnostic scale run completed the UI and Arrow checks, then failed the network-origin assertion on the app's Google Fonts requests. The retained scale matrix used the loopback-only request route and passed. All trials used synthetic data and one live browser at a time.
