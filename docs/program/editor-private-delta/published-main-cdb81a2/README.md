# Published main private-reader gate

[Corrected head `77d5c5f` passed protected staging on its own GitHub artifact.](guarded-77d5c5f/README.md) The evidence below preserves the separate published-default and original opt-in results.

**Not qualified.** The default editor in main CI run [48667404260](https://github.com/daxis-io/axon/actions/runs/48667404260) does not package the opt-in Delta facade. The editor chunk initializes the connector feature parser with an empty environment. The [54-file inventory](main-static-manifest.json) contains a brokered worker and query chunk but neither facade glue nor facade WASM. This is a packaging result, not a browser runtime regression. No protected deployment or scoped session was needed for this result.

| Identity | Value |
| --- | --- |
| Pinned main | `cdb81a24e458572a853b6d41bac34419f67e73ff` |
| Git tree | `2fbec9708bdc8f4d055295d0956d864c7d8c4298` |
| Source tar SHA-256 (`git archive --format=tar`) | `bd511b60dc85bf1639a0fb1319fe85377da9064a933a0dc3bca7a6b6bdf14d43` |
| Release job / attempt | `149602901805` / `1` |
| Prebuilt ZIP / SHA-256 | `16469516363` / `46e5ee60c5804432cb660317e79e6c0b25e6245dd60cb15cdb36172c88f42a14` |
| Release evidence ZIP / SHA-256 | `16469501377` / `4d643235c8984c8b23f91771b2a7460928eabd7a3316756e90832336893cecc6` |
| Static inventory SHA-256 | `9b99fddf7a8e6f6c044fb17702dc56a243d52b8de2b1f9e4d9c433a089852bcb` |
| Default WASM / SHA-256 | 29,960,563 bytes / `95a7b7028f4c374dfeaefad01e1715fd55033da5504f76e200a1b1f885f3eae0` |
| Default WASM CI Brotli / SHA-256 | 4,015,416 bytes / `f38e4be953ec8984495beaa8b647a29ba09ceac908bd5955307871407d714809` |

The runtime manifest names the pinned commit with `source_dirty: false`. The [release manifest](receipts/main-release-manifest.json) identifies the CI run, and the [release attestation](receipts/main-wasm-attestation.json) ties the extracted WASM and Brotli evidence to the same commit, Cargo lock and stack lock. The Brotli count describes the release-evidence file, not an HTTP response. Private-reader network and cache measurements are inapplicable to the default artifact.

## Reproduce the default-artifact result

Run from the pinned checkout. The commands use the downloaded bytes, not a rebuild.

```bash
set -euo pipefail
umask 077
proof=target/published-main-private-read
mkdir -p "$proof"
main=cdb81a24e458572a853b6d41bac34419f67e73ff
test "$(git rev-parse HEAD)" = "$main"
gh api repos/daxis-io/axon/actions/artifacts/16469516363/zip > "$proof/prebuilt.zip"
gh api repos/daxis-io/axon/actions/artifacts/16469501377/zip > "$proof/release-evidence.zip"
echo "46e5ee60c5804432cb660317e79e6c0b25e6245dd60cb15cdb36172c88f42a14  $proof/prebuilt.zip" | shasum -a 256 -c -
echo "4d643235c8984c8b23f91771b2a7460928eabd7a3316756e90832336893cecc6  $proof/release-evidence.zip" | shasum -a 256 -c -
unzip -q "$proof/prebuilt.zip" -d "$proof/prebuilt"
unzip -q "$proof/release-evidence.zip" -d "$proof/release"
jq -e --arg main "$main" '.axon_commit == $main and .ci_run_id == "48667404260" and .ci_run_attempt == "1"' \
  "$proof/release/release-manifest.json"
wasm=$(jq -er .wasm_path "$proof/release/release-manifest.json")
bash apps/axon-web/scripts/verify-build-output.sh "$proof/prebuilt/static"
node --experimental-strip-types apps/axon-web/scripts/browser-runtime-build.ts verify "$proof/prebuilt/static" "$main"
bash tests/conformance/verify_wasm_stack_attestation.sh \
  --attestation "$proof/release/wasm-stack-attestation.json" --axon-commit "$main" \
  --stack-lock wasm-stack.lock.toml --cargo-lock Cargo.lock --wasm "$proof/prebuilt/$wasm" \
  --compressed-asset "$proof/release/$(basename "$wasm").br"
python3 - "$proof/prebuilt/static" > "$proof/main-static-manifest.json" <<'PY'
import hashlib, json, sys
from pathlib import Path
root = Path(sys.argv[1])
files = {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
         for p in root.rglob('*') if p.is_file()}
assert len(files) == 54
assert not any(p.startswith('assets/delta-facade-') for p in files)
print(json.dumps(files, sort_keys=True, indent=2))
PY
echo "9b99fddf7a8e6f6c044fb17702dc56a243d52b8de2b1f9e4d9c433a089852bcb  $proof/main-static-manifest.json" | shasum -a 256 -c -
```

## Opt-in CI candidate

Dispatch `CI` with `private_reader_candidate=true` on the candidate ref. This publishes `axon-web-private-reader-staging-candidate` from a separate static output directory. The updated build command checks the real Git checkout against the requested clean commit before invoking Vite. It requires a source-matched default `dist` and its assets directory and rejects a private facade there. The release workflow accepts only successful main-branch `CI` push runs at the requested commit and downloads `axon-web-qualified-prebuilt`, never the dispatch candidate.

The **original tested opt-in candidate** is [48705699388](https://github.com/daxis-io/axon/actions/runs/48705699388) at `0ba49d420c6c4c2ddd0643caffd21a3626fb9d10`. Its direct parent is pinned main and its source diff is limited to `.github/workflows/ci.yml`. It reused the ordinary browser job's WASM inputs, not the separate Vercel release artifact's WASM bytes. The guarded-build dispatch [48708289451](https://github.com/daxis-io/axon/actions/runs/48708289451) is a different source commit and is not covered by the original hosted verdict. No local application build was deployed.

| Identity | Value |
| --- | --- |
| Candidate Git tree | `a24be5ca1bb78ffaa1467d9368e4f9343d5f09fa` |
| Candidate source tar SHA-256 | `3466305cd1fd2d9c02e01b3a1ec05219dd9d7f5fdb76bdb9d4852834a9eded5a` |
| Browser job / attempt | `149716180814` / `1` |
| Candidate ZIP / SHA-256 | `16483812162` / `15a6bd4f6003df4d7f0f8758af2af36b9c6233b697b535d598932a30e53288be` (12,080,054 bytes) |
| [Candidate bundle manifest](bundle-manifest.json) SHA-256 | `f97c061fe6f8a819be34b7c5c8033f9e746e78810a8b05e62bb2616747022103` (56 files) |
| Reviewed broker / broker tree | `48e09d9bd5f820b47ffe900643503d5dfa83239c` / `a8d76fb7689d2a11f76a3c1537d7f079731a432a` |
| Protected preview | `dpl_9TXGT7fwDiht4GMXuE5iiS4D4CWF` at `https://axon-private-editor-staging-bjuup63ua-daxis-tech.vercel.app` |
| Original HTTP verification SHA-256 | `86f1c316aa4d6e44daba56118687eb0906766d300203aa00b37fc31f83d0c8d3` |

The retained ZIP has **56 unique file members**. Their exact names and content hashes match the 56 static manifest entries. The [redacted `verifyDist` output](receipts/verify-dist.json) records the inventory digest and **58 planned HTTP paths**: one for each file, including `/index.html`, plus `/` and `/connect`. The [HTTP receipt](receipts/verification.json) records that those requests ran. Each supplemental route returned HTTP 200 and matched the manifest hash for `index.html` byte-for-byte. The static checker rejects missing and extra file paths before checking file hashes. The HTTP checker verifies the expected routes, not every route the origin may expose.

The protected project is `daxis-tech/axon-private-editor-staging`. The reported authority is `mock_broker` over the private S3 copy of the ten-object synthetic #148 fixture, not Unity Catalog or Delta Sharing. The verdict also does not cover browser writes or production. The protected candidate did not replace [#191's preview](../main-ce01460/README.md), which used a different editor build and manifest. The runner rejected the candidate receipt at #191's origin, and rejected #191's receipt even at its own origin.

The [HTTP verifier](receipts/verification.json) matched the live S3 inventory, confirmed preview protection, and revoked its two disposable sessions. The facade's Brotli response was 5,198,389 bytes (SHA-256 `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1`, decoded SHA-256 `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a`) with HTTP `Content-Encoding: br`, `Content-Type: application/wasm` and `x-vercel-cache: MISS` on that request. The companion JS is 33,335 bytes (SHA-256 `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651`). The candidate's separate 29,960,563-byte default WASM hashes to `88a5502e8e8d2c431a149a2da7667c7f737510916a17c9a2c48fb5f7384da9f2`.

## Signed-in browser result

**Passed on the opt-in CI candidate.** The original live browser runner at `b8d1984ee6c1f7eb9bafdfa73394c38c41a9838e` ran `--staging-test-broker` in [Chromium 143](receipts/chromium.json), [Firefox 144](receipts/firefox.json), and [WebKit 26](receipts/webkit.json). It reverified 58 served paths before loading the project session. The redacted receipts report one matching v6 row and two matching v7 rows, along with the checker result and snapshot-specific IPC digests. The original trial did not retain the IPC bytes. The independently replayable schema, value, and negative-control evidence is from the second hosted trial below.

Every engine correlated the approved renewal to the same rejected expired v7 range, not an earlier successful range. Generation one returned `403 grant_expired`. After refresh, generation two returned `206` for the same object and the same half-open `[start,end)` byte bounds, equivalent to HTTP `Range: bytes=start-(end-1)`. Denied renewal published zero grid rows and zero Arrow messages. The live runner reported that the next authorized query in the same editor returned the expected `value_5` projection. Recovery has only the redacted IPC result and digest, not a retained stream for independent replay. Reconnecting to v6 cleared stale rows.

The trial created an immutable protected preview in the existing staging project and used the existing S3 fixture and broker state store. It did not create an S3 bucket, DynamoDB table, IAM role or other authority infrastructure. The broker acknowledged browser-session revocation with HTTP 200 in the [receipt](receipts/revocation.json), and the verifier separately recorded two successful revocations. No post-revocation rejection was probed. The [provider readback](receipts/provider-after.json) records what was queried in the isolated project at that time, not account-wide state.

| Phase (each engine) | Broker requests / request body / response body | S3 requests / response body |
| --- | --- | --- |
| Approved renewal | 18 / 342 B / 41,479 B | 17 / 43,105 B |
| Denied renewal | 10 / 247 B / 39,420 B | 9 / 41,677 B |

The [summary](receipts/hosted.json) records the remaining phases and raw-receipt digests. Counters are broker-observed body bytes, not complete on-wire totals or CDN logs. All browser facade responses reported CDN `HIT` after preflight. Chromium and Firefox reported 5,198,689 worker transfer bytes on first connect, then zero on subsequent phases. Only Chromium explicitly labeled those subsequent deliveries `cache`. WebKit reported zero even on first connect, so its timing does not establish a cold transfer or a browser cache hit. No per-query CDN byte counts or isolated WASM compilation times were available.

## Re-review evidence replay

A second signed-in trial ran on the **same retained original GitHub artifact and deployment** with the capture-capable browser runner files in `8554d12a6373a6ca9d304416ea07feca247b5099`. The HTTP verifier's inherited `RUNNER` pin `8bd7b122c06b6465a3d6d5563cefb107aeb72426` identifies the renewal checker it loads from Git. It is not the browser runner revision for either trial.

The captured streams from all three engines agreed byte-for-byte at each snapshot. The [replay directory](receipts/ipc-replay) retains one 712-byte stream per version and SHA-256 bindings to all six browser observations, the PyArrow 22.0.0 checker and the HTTP receipt for the actual deployment. This is captured IPC, not regenerated fixture output. The replay verified v6 `(4, value_4)` and v7 `(4, value_4), (5, value_5)`, with nullable `id: int64` and `value: string_view` in that order. It rejected altered names, types, field order, nullability, and substitution of the other snapshot. The captures cover exact-version v6 and approved v7, not recovery. The replay trial has its own [revocation acknowledgment](receipts/ipc-replay/revocation.json).

```bash
uv run --python 3.11 apps/axon-web/tests/private-delta/replay-staging-ipc.py \
  docs/program/editor-private-delta/published-main-cdb81a2/receipts/ipc-replay
```

The [replay pin](receipts/ipc-replay/pin.json) binds the newly produced receipt by digest. That digest is not independent evidence of the origin. The HTTP verifier checked the provider-bound deployment and served files against the ZIP-derived static manifest, and the runner repeated the origin and byte checks before using the trial session. The same hash bind is used by the offline replay to detect substituted receipts.

See the [rerun commands](rerun.md) for the exact download, origin verification, signed-in gate and focused offline tests.
