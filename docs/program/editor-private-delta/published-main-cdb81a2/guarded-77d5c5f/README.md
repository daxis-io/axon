# Guarded CI candidate at `77d5c5f`

**Passed on the exact GitHub-built artifact** in Chromium, Firefox and WebKit on the existing protected Daxis staging project. This is separate from the original `0ba49d4` trial and the superseded `bcbb0bf` dispatch. Neither was used to qualify this bundle.

| Identity | Value |
| --- | --- |
| Build-producing source | `77d5c5fdac6ded0b2edd170047a36458b5166368` |
| Git tree / source tar SHA-256 | `9d463955e942b011f097f67ed3fe425f20f3d2bd` / `4545301efbfb573e6cc3b1b19d808c754b7d00c238ad7bc59f4d11b0a80ff780` |
| [Opt-in CI run](https://github.com/daxis-io/axon/actions/runs/48709490277) / browser job / attempt | `48709490277` / `149728898259` / `1` |
| [GitHub ZIP](artifact.json) | `16485583901`, 12,080,055 bytes, SHA-256 `95faff49b709c0e91a3e4a087a350684239c1e81e03f4974ccb7e787a583b090` |
| [Static manifest](bundle-manifest.json) | 56 files, SHA-256 `222bc500f1912f0e0abab4284769426f3d4898a9fa9ee560d87b456729d2d56d` |
| Protected preview | `dpl_s8JUvGvM33ufgoEaWfZX8LPfqdbv` at `https://axon-private-editor-staging-r3v15g1ha-daxis-tech.vercel.app` |
| Broker / browser runner | `48e09d9bd5f820b47ffe900643503d5dfa83239c` / `e4e3542ee38d29694ae8c3de5ea8ad1fc56701ba` |
| [HTTP receipt](receipts/verification.json) | SHA-256 `0d6c6539b56d71cf0f9121f553aa6382f53972b6a84606392f01de993fce195e` |

The ZIP digest matched GitHub's artifact metadata. Every extracted file matched the manifest and the clean runtime manifest named `77d5c5f`. Comparing with the original opt-in ZIP, there were no added or missing paths and only `axon-runtime-build.json` differed. The candidate's default WASM digest is `88a5502e8e8d2c431a149a2da7667c7f737510916a17c9a2c48fb5f7384da9f2`. This is not the published main release WASM digest `95a7b7028f4c374dfeaefad01e1715fd55033da5504f76e200a1b1f885f3eae0`.

The [static check](receipts/verify-dist.json) accounts for all 56 files and plans 58 requests, including `/` and `/connect` as separate rewrites of `index.html`. The HTTP verifier and live browser runner each matched all 58 responses against the selected manifest before using the scoped browser session. The guarded pin rejected the old ZIP, the new receipt at the retained origin, and the old receipt at its own origin. No editor rebuild took place in the preview packaging step.

## Live results and independent IPC replay

[Chromium 143](receipts/chromium.json), [Firefox 144](receipts/firefox.json) and [WebKit 26](receipts/webkit.json) each passed v6 `(4, value_4)` and v7 `(4, value_4), (5, value_5)`. The [IPC pin](receipts/pin.json) binds the v6 and v7 captures to all six browser observations, the verifier SHA-256, the exact deployment and the PyArrow checker. The two retained 712-byte streams independently replay all six schema and value checks. PyArrow verified field order, nullable `id: int64` and `value: string_view`, and rejected altered schema and wrong-snapshot controls.

In each engine, approval retried the same rejected expired v7 range. The generation-two `206` matched the generation-one `403 grant_expired` object and half-open `[start,end)` bounds. Denial published zero Arrow messages and zero grid rows. The next authorized query in the same editor returned the expected `value_5` projection. Recovery has a redacted checker result and digest only, not independently replayable bytes.

The verifier checked the live inventory against the ten-object synthetic fixture and revoked its two sessions. The broker acknowledged [revocation of the browser trial session](receipts/revocation.json) with HTTP 200. The copied session and deployment credentials were then removed. No post-revocation request was sent. The [provider readback](receipts/provider-after.json) adds only the new READY preview to the [before snapshot](receipts/provider-before.json). The four prior previews remained READY and the project had no production deployment or aliases. The trial used the existing broker state and S3 fixture, with authority `mock_broker`. It did not provision cloud infrastructure or qualify a real UC or Delta Sharing provider, writes, or production behavior.

The verifier fetched 5,198,389 Brotli facade body bytes and reported CDN `MISS`. Chromium and Firefox reported 5,198,689 transfer bytes on first connect and zero on subsequent loads. Only Chromium labeled subsequent deliveries as browser cache. WebKit reported zero even on first connect, so its Resource Timing does not prove a cold transfer or browser-cache hit. The [hosted summary](receipts/hosted.json) has broker and storage body counters. Per-query CDN bytes and isolated WASM compilation timing were not measured.

## Build input equality

The artifact continues to name its build-producing revision, not the later evidence head. The source diff from `77d5c5f` is limited to the `published-main-cdb81a2` evidence subtree and the staging-only entry in `build-pin.mjs`. All other tracked paths, including the candidate workflow, the build script, the app sources, lockfiles, and release workflow, are identical. The pin's call sites are tests and staging tools, not the app build.

```bash
build=77d5c5fdac6ded0b2edd170047a36458b5166368
git merge-base --is-ancestor "$build" HEAD
git diff --exit-code "$build" HEAD -- . \
  ':(exclude)apps/axon-web/tests/private-delta/build-pin.mjs' \
  ':(exclude)docs/program/editor-private-delta/published-main-cdb81a2/**'
git grep -l 'build-pin.mjs' HEAD -- apps/axon-web infra/staging/private-editor
```

## Rerun the guarded preview

Set these pins, then run the [protected replay commands](../rerun.md) with the existing staging operator and provider profile. That replay checks the ZIP and runtime source and rebinds the already retained preview without another deployment.

```bash
export AXON_STAGING_BUILD_SOURCE=77d5c5fdac6ded0b2edd170047a36458b5166368
export AXON_STAGING_CI_RUN=48709490277
export AXON_STAGING_ARTIFACT_ID=16485583901
export AXON_STAGING_ZIP_SHA256=95faff49b709c0e91a3e4a087a350684239c1e81e03f4974ccb7e787a583b090
export AXON_STAGING_DEPLOYMENT_ID=dpl_s8JUvGvM33ufgoEaWfZX8LPfqdbv
export PLAYWRIGHT_BASE_URL=https://axon-private-editor-staging-r3v15g1ha-daxis-tech.vercel.app
```

Replay the checked-in exact IPC captures without cloud or browser access.

```bash
uv run --python 3.11 apps/axon-web/tests/private-delta/replay-staging-ipc.py \
  docs/program/editor-private-delta/published-main-cdb81a2/guarded-77d5c5f/receipts
```
