# Local scale qualification of the opt-in private Delta editor

Chromium 143.0.7499.4, Firefox 144.0.2, and WebKit 26.0 passed the production editor's Connect → Run flow against the repository's first-party test broker and disposable loopback MinIO. Chromium repeated the flow with the same fixture, Arrow digests, and measured request and byte counts. The larger run exercised 65,536 active rows in eight files with 32 Parquet row groups at v7. It returned two selective rows and one full-scan aggregate row.

## Inputs

| Input | Retained identity |
| --- | --- |
| Branch base | `1f49645f0b7f7d6f264b44a698271128a05b5ac1` |
| Clean harness commit | `90bc5c129ac14aea8bd50a5a804e2ed73d66754f` |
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

The generator reuses the V2 Parquet checkpoint schema, metadata and sidecar layout from the five-row fixture. It writes nine deterministic 8,192-row files of four 2,048-row groups each, totaling 17,372,316 data bytes on disk. V5 references eight files via the sidecar. V6 removes the eighth file and v7 adds a distinct ninth file. V7 has 15,442,088 active data bytes. The tests verify MinIO returns HTTP 403 for anonymous listing and reading and the broker returns HTTP 401 for an anonymous plan. A separate authenticated v6 table-scope probe reads and hashes the v7 commit. The measured v6 Connect and Run each list both commits, read the V2 checkpoint and sidecar and fetch v6 without reading v7 or its new data file.

The v7 selective query returns IDs 57,343 and 65,536. The v6 repin returns only 57,343 and clears prior grid rows. Python computes each value as SHAKE-256 hex over the ASCII row ID. An independent PyArrow check uses that specification to validate the field names, order, physical types, nullability, and all captured rows. It rejects a renamed field and a wrong value encoded as valid Arrow. The full-scan SQL counts rows and sums both the IDs and the lengths of the payload strings, yielding `(65536, 2214559744, 14614528)`. It requires reading payloads while keeping the Arrow output to 968 bytes.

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

Static origin and MinIO requests carried zero body bytes. The broker records HTTP body lengths, including error payloads and data responses, and MinIO records S3 list pages, HEAD and ranged GETs. The gate checks the MinIO range response's encoded key and status and checks that its size equals the range width and broker body length. Static counts include as-served content encoding. Pre-footer bytes count the portions of Parquet range bodies before the footer boundary derived from the fixture. Both v7 queries touched every active file's footer, and the selective query read pre-footer bytes from two files versus eight for the scan. Totals omit TCP/TLS, HTTP headers, fixture setup and preflight requests. Hop counts describe the same bytes at different boundaries. The denied run read one eight-byte Parquet trailer before forcing expiry. The browser context aborted external HTTP(S) requests in the scale flow, including the production stylesheet's font request.

| Phase | Worker result, ms | UI observed, ms | Peak sampled Chromium RSS, KiB |
| --- | ---: | ---: | ---: |
| Cold Connect v7 | — | 1,180 | 523,936 |
| Selective v7 | 403 | 870 | 576,000 |
| Full scan v7 | 602 | 866 | 643,232 |
| Approved renewal | 4,625 | 4,883 | 667,584 |
| Denied renewal | — | 4,877 | 693,920 |
| Recovery | 366 | 384 | 659,728 |
| Reconnect v6 | — | 1,199 | 741,600 |
| Selective v6 | 352 | 364 | 689,600 |

Connect timing runs from entry into the driver through observed activation of the pinned catalog. Run timing starts at the trusted UI click and ends on receipt of the worker's Arrow message or on the driver's observation of the completed grid or failure. Grid timing includes Playwright polling. The private worker returns one buffered result, so there is no separately exposed first-batch timestamp. Renewal times include the test broker's intentional expiry wait. These are local elapsed samples with no matched performance baseline.

For memory, the driver samples `ps -ax -o pid=,ppid=,rss=` about every 50 ms when available, with one request in flight. It sums resident KiB over the Playwright-launched Chromium root and its descendant processes at each usable sample and keeps the observed maximum per phase. Each peak included four processes. Samples span the phase, including UI checks, and capture a point-in-time process tree. Shared resident pages can be counted in multiple processes and transients between samples can be missed. The RSS figures include browser and renderer overhead. JS heap usage, live WASM linear memory, and Firefox/WebKit memory were unavailable in this gate. The module byte sizes above describe artifacts.

## CPU-bound Cancel on the checksum pin

The [existing CPU witness](../cpu-cancellation/README.md) used the original small fixture and the same checksum-fixed production bundle as the scale runs. It observed Parquet body delivery, then Web Crypto activity on the Wasm stack during the matched CPU workload. All three engines reached the cancellation witness and emitted one cancelled terminal, zero late IPC messages, and zero cancelled grid rows. Each recovered with a fresh authorized Run. The completed control returned `(1200000, 720215400000)`.

| Browser | Witness delivery to Cancel, ms | Cancel to terminal, ms | Click command to worker close notice, ms | Post-Cancel poll return / attempted IPC |
| --- | ---: | ---: | ---: | --- |
| Chromium | 19.8 | 0.8 | 188.6 | 293 RNG calls / 712 bytes |
| Firefox | 30 | 2 | 47.4 | Unobserved |
| WebKit | 28 | 1 | 25.6 | Unobserved |

The Chromium negative control bypassed native worker termination in the test wrapper. It delivered one late 712-byte result 158.3 ms after Cancel and exited 1 with `CPU_LATE_IPC`. The normal Chromium run observed the busy Wasm poll return and an attempted IPC post after Cancel. Firefox and WebKit worker-close observations leave CPU preemption unclassified. This gate shows cancellation result isolation and recovery for the witnessed workload.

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

Append `chromium` after `--scale` for the Chromium-only cost and correctness trial. If the GitHub artifacts expire, a locally retained ZIP with the same digest supplies the same build. The gate compares every candidate file with the committed manifest before opening a browser.

## Independent review contract

Check that the diff from `1f49645f0b7f7d6f264b44a698271128a05b5ac1` stays within the private-Delta test and evidence directories. Verify the ZIP and facade members, then replay the committed receipts using the commands below. From a live rerun, require matching fixture and oracle identities, V2 checkpoint and sidecar reads, both visible commits at v6, zero v7 range access during the v6 execution, the same Arrow rows and schema, and the recorded renewal and recovery decisions. Check that RSS comes from the launched Chromium process tree and that the reports use observed HTTP body bytes. Static requests, elapsed times, and RSS samples can vary across reruns. To review cancellation, match the CPU witness and range-body evidence, require a clean cancelled terminal with no late publication and successful recovery, and confirm the negative control fails for late IPC.

Run from the worktree root after `npm ci` in `apps/axon-web`. The replay recomputes phase cost totals from the request records, checks bounded Arrow captures and the wrong-snapshot control, and verifies the four CPU receipts.

```bash
(
set -e
gate=90bc5c129ac14aea8bd50a5a804e2ed73d66754f
evidence=docs/program/editor-private-delta/local-scale
git diff --exit-code "$gate" HEAD -- . ":(exclude)$evidence/**"
(cd "$evidence" && shasum -a 256 -c SHA256SUMS)
cd apps/axon-web
node --input-type=module - "$gate" "../../$evidence" <<'JS'
import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { phaseCosts } from './tests/private-delta/scale-costs.mjs';
import { verifyCpuEvidence } from './tests/private-delta/cpu-cancellation.mjs';
import { verifyRenewal } from './tests/private-delta/staging-evidence.mjs';

const [gate, evidence] = process.argv.slice(2);
const read = (file) => JSON.parse(readFileSync(`${evidence}/${file}.json`));
const wasm = '3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019';
const bundle = 'e447d4f6ec2a7d92ff346df48b2dd6cde4f37768eb54368258f09c2686f43fba';
const fixture = '99400e828023cf241f4b79eb308ea4c989284937f56e72c2deeb6831448886e4';
const oracle = '2e6b10aeb9820d98c667f39652de0faeb261d63c268201fcab1e1e6bdcb65069';
const checker = ['run', '--python', '3.11', '--with', 'pyarrow==22.0.0', 'python', '-B',
  'tests/private-delta/scale_fixture.py'];
for (const engine of ['chromium', 'firefox', 'webkit']) {
  const r = read(`receipts/${engine}`);
  assert.equal(r.harnessCommit, gate);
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
  assert.equal(r.harnessCommit, gate);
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

The browser matrix ran with the pinned `AXON_STAGING_BUILD_SOURCE` and the commands above. It passed three browser flows, each with two Connect operations, five successful Runs and one denied Run. Chromium first ran with `--scale chromium` and matched the matrix's fixture, Arrow digests and hop totals. The CPU gate passed three browser flows, each with a completed control, one cancelled Run and one recovery. The Chromium negative invocation failed at the expected late-IPC assertion.

The original five-row Chromium flow passed. The Node file set passed 13 collected cases. Vitest passed 704 collected cases across all 76 files in the configured web unit suite. For the typecheck and unit suite, the generated default bindings came from the same source revision's [CI size-report ZIP](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16559670769), SHA-256 `ef8be4b8addf6626a40c40f8673b2cd892bb6127f4681af3d8d4e74d0c2d9170`. The default bindings support the source checks and are separate from the facade served by the browser gate.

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
