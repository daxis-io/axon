# CPU-bound Cancel in the opt-in private Delta editor

The production editor already cancels the admitted private Run at its publication boundary. The test drives the normal Connect, Run and Cancel controls against the retained opt-in production bundle, authenticated loopback broker and disposable MinIO. This gate adds no production code and changes no feature defaults.

**Worker termination is not cooperative DataFusion cancellation.** Each admitted Run owns one facade worker. Cancel aborts its lifetime and calls native `Worker.terminate()`. In the measured Chromium run, the old worker finished its in-flight Wasm turn and attempted to post its result after Cancel. No result from that Run reached the editor. The worker closed within the measured bound, and the same mounted editor completed another authorized query on a fresh worker. The bound here is for the bounded fixture workload, not a hard CPU preemption guarantee for arbitrary SQL.

## Work and witness

The completed control and interrupted run used the same SQL and pinned Delta snapshot v7. The query scans the fixture row with `id = 5`, expands it by a 1,200,000-element range, and aggregates the generated index and the length of a volatile DataFusion UUID per row. UUID values vary, but every value is 36 characters long. A Python integer sum over the range and fixture ID independently predicts `(1200000, 720215400000)`. PyArrow checks both output types and values against that oracle, and the gate independently checks the displayed grid. The recovery query returns the v7 fixture's `value_5` through a new authorized read in the same browser session.

The loopback harness imports the byte-identical production worker in a test-only wrapper. It observes completed private Parquet response bodies and genuine Web Crypto reseeds on the worker's Wasm stack. It delegates calls and results unchanged. DataFusion 54's `uuid()` fills its batch from `rand::ThreadRng`, whose synchronous reseed path crosses into Web Crypto every 64 KiB. The gate waits for reseed 24 after the last data body. It requires the same Wasm stack in both runs, no subsequent broker operation on either request, and a trusted Cancel click before the witnessed activation returned. A microtask queued at the reseed distinguishes an activation returning from a CPU-bound worker that never reports a return. The control reaches reseed 293 before reporting the return and posting its IPC. An independent worker observer records attempted posts and browser worker closure. None of these hooks pauses the query.

The editor execution controller records an admitted `SESSION_PROXY` request, exactly one terminal delivery and no invariant violations. The positive runs' production Plan shows `deltalake_core::delta_datafusion::table_provider::next::DeltaScan · snapshot v7`. The worker buffers Arrow chunks privately and transfers one result buffer only on success. There are no previously exposed streaming batches to preserve. The test observes zero delivered IPC and zero visible rows for the cancelled Run, including the period when the prior control's result could otherwise become stale. It leaves the old worker observer attached during recovery and until 2 s after Cancel. It requires a single terminal within 1 s and observed worker close within 2 s.

## Results

Elapsed times are in milliseconds. The control and cancel trials have distinct correlated request IDs. The timestamps, probes, browser versions and IPC digests are in the linked receipts.

| Browser | Control witness → terminal | Cancel witness → click | Click → cancelled terminal | Click → old worker close | Click → recovery terminal | Cancelled Wasm turn |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| [Chromium 143.0.7499.4](chromium.json) | 191.3 | 17.8 | 0.9 | 166.1 | 152.7 | Returned and attempted a 712-byte IPC post about 166 ms after the click. No IPC was delivered. |
| [Firefox 144.0.2](firefox.json) | 1,047 | 30 | 2 | 22 | 605 | No activation return or IPC post observed. |
| [WebKit 26.0](webkit.json) | 131 | 37 | 1 | 1 | 590 | No activation return or IPC post observed. |

One negative control omitted the native terminate call for only the cancelled Chromium worker in the test wrapper. The UI still reported a single cancellation and no rows, but the cancelled request delivered one late IPC message and its worker remained open at the observation cutoff. The gate failed on the IPC assertion. This isolates why the UI status alone is not evidence of worker cancellation. [Negative control receipt](chromium-without-terminate.json)

## Pinned inputs

| Input | Identity |
| --- | --- |
| Branch base | `12045580ef99dee2dd2b7990570acb7cb4377462` |
| Gate source | `7de5e04e05b3b7088f90a3b1bfabffd21ea09cc7` |
| Clean production bundle source | `77d5c5fdac6ded0b2edd170047a36458b5166368` |
| Guarded opt-in GitHub Actions artifact | Run `48709490277`, artifact `16485583901`, ZIP SHA-256 `95faff49b709c0e91a3e4a087a350684239c1e81e03f4974ccb7e787a583b090` |
| All 56 static paths, digest of the ordered manifest | `222bc500f1912f0e0abab4284769426f3d4898a9fa9ee560d87b456729d2d56d` |
| Delta facade Wasm, decoded | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` |
| Wire Brotli and bindgen JS SHA-256 | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` / `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Synthetic fixture | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`, v7 |
| Fixture manifest and independent oracle SHA-256 | `ae91bff5b43fd584d5cfdbfff073c4f6d005c893979927b8dcb9219f4163892f` / `33c9b4b9638433316351a4850dd8bea12fa26e5b46b5f8f5ebac879a5e746fb5` |

The guarded build and branch base have identical app source, app build inputs and Rust facade inputs. The branch only adds test code and evidence. Both the staging ZIP and the expanded files were verified, and each engine received the original 5,198,389-byte Brotli representation. No browser artifact was rebuilt or attributed to changed production source. [Guarded build receipt](../published-main-cdb81a2/guarded-77d5c5f/README.md)

## Rerun locally

Use Node 25.4.0, the locked Playwright 1.57.0 browsers, `uv` with Python 3.11, and MinIO on PATH. The fixture uses local ephemeral credentials and a disposable volume. No staging operator credentials, UC, cloud deployment or provisioning are used.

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
node --experimental-strip-types --input-type=module -e \
  'import {verifyDist} from "./infra/staging/private-editor/deploy.mjs"; console.log(verifyDist(process.argv[1]));' \
  apps/axon-web/dist
git diff --exit-code "$AXON_STAGING_BUILD_SOURCE" HEAD -- \
  Cargo.toml Cargo.lock .cargo crates apps/axon-web/{Cargo.toml,src,examples,scripts,public,package.json,package-lock.json,vite.config.ts} \
  poc/roeap-browser vercel.json

cd apps/axon-web
npm ci
export PLAYWRIGHT_BROWSERS_PATH="$proof/browsers"
npx playwright install chromium firefox webkit
export TMPDIR="$proof/tmp" AXON_RECEIPTS="$proof/trial"
npm run test:browser:private-delta -- --cpu-cancellation
```

The gate writes the per-engine request IDs, storage ranges, timing and ordering, lifecycle deliveries, worker-close notices, and IPC digests. It does not retain credentials or raw Arrow bytes. Add `chromium`, `firefox` or `webkit` after `--cpu-cancellation` to run one engine.

## Verification

- The three-engine matrix passed twice with the same gate source. In the repeat, click-to-terminal was 1 ms on Chromium, 7 ms on Firefox and 1 ms on WebKit. Old worker close was observed at about 168 ms, 27 ms and 1 ms respectively. The repeat again observed Chromium's worker return after Cancel, and no captured return on Firefox or WebKit.
- From `apps/axon-web`, `npm run test:browser:private-delta -- chromium` passed the existing Connect, renewal approval and denial, recovery and repin flow against the guarded bundle.
- From `apps/axon-web`, `npm run lint`, `npm exec -- tsc --noEmit`, and `npm exec -- prettier --check tests/private-delta/{broker,editor-flow,editor,cpu-cancellation}.mjs` passed. Type checking and the focused unit suite used retained generated default bindings to resolve existing imports. The production browser matrix used only the guarded bundle.
- `npm exec -- vitest run src/editor/private-execution-ownership.test.ts src/editor/execution-ownership.test.ts src/services/execution-lifecycle.test.ts src/services/query.test.ts src/state/slices/run.test.ts` passed 54 collected cases in five files.
- With `AXON_STAGING_BUILD_SOURCE` set as above, `node --test tests/private-delta/{hosted-authority,package-contract}.test.mjs` passed 10 collected cases. These are local tests, not a hosted staging replay.

To repeat the negative control, skip only the delegated `terminate()` inside the test wrapper's worker `terminate` override when its captured phase is `cancel`. Leave its timestamp recorder and the production bundle untouched. Run the same command with `--cpu-cancellation chromium` against a new receipt directory. This run must exit nonzero at the cancelled worker's IPC count, with an actual count of 1.
