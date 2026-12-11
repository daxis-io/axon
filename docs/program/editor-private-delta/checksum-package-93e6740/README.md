# Hosted qualification of the checksum facade

The opt-in editor build at `93e6740f629ffc741b51283db1b25cdc9b019d79` uses the exact JS and Brotli members of [Kernel checksum qualification artifact 16556843376](https://github.com/daxis-io/axon/actions/runs/48846212903/artifacts/16556843376). The [original package evidence at #208 head 579301dc](https://github.com/daxis-io/axon/blob/579301dcac86a29ae3233ba90b5ff5002b4f73af/.github/qualification/kernel-checksum/EVIDENCE.md) records Kernel `830cf001f807d5a9fc6a687061efc0319e7ab899` and Core `fb524abf2c71227186560ea022fff78cc297c618`. [Provenance](provenance.json) binds those inputs to the wrapper archive, the clean editor build and the protected preview. The earlier `kernel-candidate/package.tar.gz` now serves historical evidence and replay.

[CI run 48851089074, attempt 1, browser job 150216408290](https://github.com/daxis-io/axon/actions/runs/48851089074/job/150216408290) built [editor artifact 16557508256](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16557508256), a 12,092,567-byte ZIP with SHA-256 `86df9069e255bf0826944dc99a39189653d934b789873491612d85e014da8256`. Its 56 files matched the [static manifest](bundle-manifest.json) with SHA-256 `e447d4f6ec2a7d92ff346df48b2dd6cde4f37768eb54368258f09c2686f43fba`. The [candidate packaging step](https://github.com/daxis-io/axon/actions/runs/48851089074/job/150216408290#step:10:2) succeeded with the [assertion that rejects facade assets in the default dist](https://github.com/daxis-io/axon/blob/93e6740f629ffc741b51283db1b25cdc9b019d79/apps/axon-web/scripts/browser-runtime-build.ts#L126-L133) before the opt-in build. The Vercel preview used the downloaded static files.

A [served preflight](receipts/served-preflight.json) matched 58 routes, including `/` and `/connect`, on protected preview `dpl_6A3TBVPvvsxnt2dZRqKMFdV2sjZP` using deployment protection access before broker operator or session authentication. The [HTTP verifier](receipts/verification.json) independently matched those routes, checked the ten-object private S3 fixture and revoked both verifier sessions. The served facade had `Content-Encoding: br` and `Content-Type: application/wasm`. Its 5,199,934-byte body and decoded module matched the source package. The browser runner verified the same routes before using the browser session.

## Signed-in results

The official runner at `3d4fb85afaef27eb3c6a7662649eeab826f72218` exercised the same-origin `mock_broker` in [Chromium 143.0.7499.4](receipts/chromium.json), [Firefox 144.0.2](receipts/firefox.json), and [WebKit 26.0](receipts/webkit.json). Each engine passed Connect → Run at exact v6 with `(4, value_4)` and at exact v7 with `(4, value_4), (5, value_5)`. PyArrow 22.0.0 independently checked rows and the ordered, nullable `id: int64` and `value: string_view` fields. Both 712-byte captures matched across the three engines. The [replay pin](receipts/pin.json) binds the captures, engine receipts, checker, HTTP verification and candidate artifact.

Each engine saw a typed generation-one expiry. Approval issued generation two and served the same object and half-open range with HTTP 206. Denial published zero grid rows and zero Arrow messages. The next authorized query returned `value_5` in the same editor, and reconnecting cleared stale rows. The [summary](receipts/hosted.json) records the correlated runner verdicts, counters and recovery check digests. The archive retains exact-version IPC; the live checker provides the recovery verdict.

On the initial attempt, Chromium passed and Firefox stopped at recovery evidence collection after its recovery IPC passed. The runner preserves a [partial receipt](receipts/initial-firefox.partial.json) with the completed phases and recovery IPC verdict. The cause of the evidence collection failure is unclassified. The [first trial session was revoked](receipts/initial-revocation.json). The second attempt used a fresh session on the same verified preview, passed all three browsers and [revoked the session with HTTP 200](receipts/revocation.json).

The [provider readback before](receipts/provider-before.json) and [after](receipts/provider-after.json) shows the five original previews remained READY, the new preview was READY and the isolated project had zero aliases. The trial reused the existing broker state and private synthetic S3 fixture. Its coverage is the first-party staging test broker and sequential read and renewal only.

## Replay

Run the independent Arrow checks against the retained exact captures.

```bash
uv run --python 3.11 apps/axon-web/tests/private-delta/replay-staging-ipc.py \
  docs/program/editor-private-delta/checksum-package-93e6740/receipts
```

For the pinned package and hosted-authority tests, run from `apps/axon-web` with Node 25.4.0.

```sh
AXON_STAGING_BUILD_SOURCE=93e6740f629ffc741b51283db1b25cdc9b019d79 \
  node --test tests/private-delta/{hosted-authority,package-contract}.test.mjs
```

On Node 22.17.0, pass `--experimental-strip-types` before `--test` for the package contract's TypeScript imports.

To reverify the retained protected preview, use the pins below with the [protected replay procedure](../published-main-cdb81a2/rerun.md). The procedure requires the authorized staging operator and the existing provider profile.

```bash
export AXON_STAGING_BUILD_SOURCE=93e6740f629ffc741b51283db1b25cdc9b019d79
export AXON_STAGING_CI_RUN=48851089074
export AXON_STAGING_ARTIFACT_ID=16557508256
export AXON_STAGING_ZIP_SHA256=86df9069e255bf0826944dc99a39189653d934b789873491612d85e014da8256
export AXON_STAGING_DEPLOYMENT_ID=dpl_6A3TBVPvvsxnt2dZRqKMFdV2sjZP
export PLAYWRIGHT_BASE_URL=https://axon-private-editor-staging-omcqunmj0-daxis-tech.vercel.app
```
