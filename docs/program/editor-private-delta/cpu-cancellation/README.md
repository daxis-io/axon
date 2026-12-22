# CPU-bound Cancel in the opt-in private Delta editor

The production editor isolates a cancelled private Run's results. The browser gate drives the normal Connect, Run and Cancel controls against the retained opt-in production bundle, an authenticated loopback broker and disposable MinIO. The PR changes only tests and evidence.

**Worker termination is not cooperative DataFusion cancellation.** Each admitted Run owns a facade worker. Cancel aborts its lifetime and the editor calls native `Worker.terminate()`. Chromium completed the busy Wasm poll and attempted an IPC post without delivering it. Firefox and WebKit closed their workers without a captured poll return or post. An absent report cannot distinguish an interruption from a dropped observation. These results qualify publication isolation and worker close for this workload, not hard CPU preemption or a shutdown bound for arbitrary SQL.

## Work and witness

The matched queries use the same SQL, Wasm stack and pinned Delta snapshot v7. The query scans fixture row `id = 5`, expands it across 1,200,000 integers and sums the generated index plus the ID multiplied by the length of a volatile DataFusion UUID. A Python integer sum and the fixture ID predict `(1200000, 720215400000)`. PyArrow checks both output types and values. The gate independently checks the displayed grid and then verifies `value_5` from a fresh authorized Run in the same editor session.

The test-only worker wrapper imports the byte-identical production worker. It delegates RNG calls and results unchanged and records real Web Crypto activity on the Wasm stack. The completed control must reach exactly 293 calls at the witnessed poll return, consistent with the 16 bytes per UUID and 64 KiB RNG reseed interval. All attributable data ranges must match worker body reads by path, start, end and byte length with a corresponding successful MinIO read. In both matched Runs all such body reads precede worker sample 24. The page consumes that sample before issuing a trusted Cancel click, without having seen a return or post. The witness-to-click delay measured on the page must be shorter than the matched worker's witness-to-return duration. The cancelled request adds no broker replies after the driver snapshots the operation count just before clicking.

The controller records admitted `SESSION_PROXY` requests. Successful runs show the core `DeltaScan · snapshot v7` in the Plan. The private worker buffers Arrow output and sends a single result, so it exposes no partial batches. The gate observes a single cancelled terminal within 1 s, no result IPC and no visible rows for that Run. It verifies recovery while continuing to watch the cancelled worker through at least 2 s after the click. The Playwright worker close notice must arrive within 2 s of issuing the click command.

## Results

Each row is from the complete matrix at the gate source below. The control witness-to-return interval uses the worker clock. Witness delivery, click, terminal, and recovery use the page clock. Worker close is separately measured on Node's clock starting **before Playwright issues the click**, so it includes input dispatch and event delivery. No latency is computed by subtracting timestamps across these clocks.

| Browser | Control witness → poll return | Witness delivery → click | Click → cancelled terminal | Click command → worker close notice | Click → recovery terminal |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Chromium 143.0.7499.4](chromium.json) | 189.6 ms | 11.2 ms | 0.8 ms | 190.6 ms | 151.7 ms |
| [Firefox 144.0.2](firefox.json) | 1,069 ms | 56 ms | 1 ms | 74.7 ms | 529 ms |
| [WebKit 26.0](webkit.json) | 126 ms | 21 ms | 1 ms | 13.5 ms | 645 ms |

Chromium's page had received reseed sample 56 at the click. It later received the poll-return notice with all 293 calls and the attempted 712-byte post, but no result IPC. The reproducible Chromium negative control skips only native termination for the cancelled worker in the test wrapper. It passed the witness, UI and recovery checks, but left that worker open through observation and delivered one 712-byte late result 172.2 ms after the click. The gate exited 1 at `CPU_LATE_IPC`, with actual count 1 and expected count 0. [Negative control receipt](chromium-without-terminate.json)

## Pinned inputs

| Input | Identity |
| --- | --- |
| Branch base | `12045580ef99dee2dd2b7990570acb7cb4377462` |
| Clean gate source, including the negative control | `78d2fc1fcbfaf25c2b9c427067d81ae2f18c3619` |
| Clean production bundle source | `77d5c5fdac6ded0b2edd170047a36458b5166368` |
| Guarded GitHub Actions artifact | Run `48709490277`, artifact `16485583901`, ZIP SHA-256 `95faff49b709c0e91a3e4a087a350684239c1e81e03f4974ccb7e787a583b090` |
| All 56 static paths, ordered manifest SHA-256 | `222bc500f1912f0e0abab4284769426f3d4898a9fa9ee560d87b456729d2d56d` |
| Delta facade Wasm, decoded | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` |
| Wire Brotli and bindgen JS SHA-256 | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` / `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Synthetic fixture | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`, v7 |
| Fixture manifest and independent oracle SHA-256 | `ae91bff5b43fd584d5cfdbfff073c4f6d005c893979927b8dcb9219f4163892f` / `33c9b4b9638433316351a4850dd8bea12fa26e5b46b5f8f5ebac879a5e746fb5` |

The runner requires a clean committed checkout, verifies the 56-file manifest byte-for-byte by digest and checks uniqueness of the worker, query, lifecycle, glue and compressed Wasm chunks. Each engine received the original 5,198,389-byte Brotli representation. No browser artifact was rebuilt or attributed to changed production source. [Guarded build receipt](../published-main-cdb81a2/guarded-77d5c5f/README.md)

## Replay the evidence

The four checked-in JSON files **are the files emitted by the gate**, copied without transformation and compared with `cmp`. The runner asserts live session and grant values are absent before writing. It keeps the IPC byte lengths and digests, not the bytes, credentials or session inputs. Older shaped receipts remain in [Git history at the previous PR head](https://github.com/daxis-io/axon/tree/9ee2392e6428e6e337578924564d90c8d95c2239/docs/program/editor-private-delta/cpu-cancellation) and are not used for this verdict.

From the worktree root, after `npm ci` in `apps/axon-web`:

```bash
gate=78d2fc1fcbfaf25c2b9c427067d81ae2f18c3619
evidence=docs/program/editor-private-delta/cpu-cancellation
git diff --exit-code "$gate" HEAD -- . ':(exclude)docs/program/editor-private-delta/cpu-cancellation/**'
(cd "$evidence" && shasum -a 256 -c SHA256SUMS)
node --input-type=module - "$gate" "$evidence" <<'JS'
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { verifyCpuEvidence } from './apps/axon-web/tests/private-delta/cpu-cancellation.mjs';
const [gate, dir] = process.argv.slice(2);
for (const name of ['chromium', 'firefox', 'webkit', 'chromium-without-terminate']) {
  const r = JSON.parse(readFileSync(`${dir}/${name}.json`));
  assert.equal(r.harnessCommit, gate);
  assert.equal(r.browser, name === 'chromium-without-terminate' ? 'chromium' : name);
  assert.equal(r.mode, name === 'chromium-without-terminate' ? 'without-worker-termination' : 'normal');
  assert.equal(r.bundleFiles, 56);
  assert.equal(r.bundleSha256, '222bc500f1912f0e0abab4284769426f3d4898a9fa9ee560d87b456729d2d56d');
  assert.equal(r.fixtureRevision, '8d52f15dfd303e1dec500afc5fd4d3cc29d414e2');
  verifyCpuEvidence(r);
  console.log(name, 'verified');
}
JS
```

An exit of zero from the diff is the harness source equality proof for the evidence-only commit. Replay checks the saved observations and oracle digest bindings. A live rerun rechecks the UI, real CPU witness and Arrow values.

## Rerun locally

Use a clean checkout of the pinned gate source (`78d2fc1fcbfaf25c2b9c427067d81ae2f18c3619`). Its lockfile selects Playwright 1.57.0 for this historical rerun. Use Node 25.4.0, `uv` with Python 3.11, and MinIO on PATH. No staging operator credentials, UC, cloud deployment or provisioning are needed.

```bash
# From the worktree root. Use a new evidence directory and an empty app dist.
export AXON_STAGING_BUILD_SOURCE=77d5c5fdac6ded0b2edd170047a36458b5166368
proof="$PWD/.proof/editor-private/cpu-rerun"
mkdir -p "$proof/tmp"
gh api repos/daxis-io/axon/actions/artifacts/16485583901/zip > "$proof/guarded.zip"
printf '%s  %s\n' \
  95faff49b709c0e91a3e4a087a350684239c1e81e03f4974ccb7e787a583b090 \
  "$proof/guarded.zip" | shasum -a 256 -c -
unzip -q "$proof/guarded.zip" -d apps/axon-web/dist
git diff --exit-code "$AXON_STAGING_BUILD_SOURCE" HEAD -- \
  Cargo.toml Cargo.lock .cargo crates apps/axon-web \
  ':(exclude)apps/axon-web/tests/private-delta/**' poc/roeap-browser vercel.json

cd apps/axon-web
npm ci
export PLAYWRIGHT_BROWSERS_PATH="$proof/browsers"
npx playwright install chromium firefox webkit
export TMPDIR="$proof/tmp" AXON_RECEIPTS="$proof/trial"
npm run test:browser:private-delta -- --cpu-cancellation

status=0
npm run test:browser:private-delta -- --cpu-cancellation chromium --without-worker-termination \
  > "$proof/negative.log" 2>&1 || status=$?
test "$status" -eq 1 &&
  grep -F 'CPU_LATE_IPC: cancelled worker must not deliver IPC' "$proof/negative.log" &&
  test -s "$AXON_RECEIPTS/chromium-without-terminate.json"
```

## Verification

From `apps/axon-web` at the pinned gate source:

- `npm run test:browser:private-delta` passed the existing Connect, renewal approval and denial, recovery and repin flow in all three browsers.
- `npm run lint`, `npm exec -- tsc --noEmit`, and `npm exec -- prettier --check tests/private-delta/{editor,editor-flow,cpu-cancellation}.mjs` passed. Type checking and the unit suite used retained default bindings to resolve existing imports. The browser matrix used only the guarded production bundle.
- `npm exec -- vitest run src/editor/private-execution-ownership.test.ts src/editor/execution-ownership.test.ts src/services/execution-lifecycle.test.ts src/services/query.test.ts src/state/slices/run.test.ts` passed 54 collected cases in five files.
- `AXON_STAGING_BUILD_SOURCE=77d5c5fdac6ded0b2edd170047a36458b5166368 node --test tests/private-delta/{hosted-authority,package-contract}.test.mjs` passed 10 collected cases in two files. These are local tests, not a hosted staging replay.
