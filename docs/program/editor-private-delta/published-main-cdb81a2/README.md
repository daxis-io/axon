# Published main private-reader gate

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

The runtime manifest names the pinned commit with `source_dirty: false`. The release attestation ties the extracted WASM and Brotli evidence to the same commit, Cargo lock and stack lock. The Brotli count describes the release-evidence file, not an HTTP response. Private-reader network and cache measurements are inapplicable to the default artifact.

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

Dispatch `CI` with `private_reader_candidate=true` on the candidate ref. It reuses the ordinary browser job's generated WASM and builds a separate enabled static directory, verifies the clean source commit, and asserts that the facade exists only in the opt-in directory. It uploads `axon-web-private-reader-staging-candidate`. The main release job and production promotion never consume it. The first dispatch is [48705699388](https://github.com/daxis-io/axon/actions/runs/48705699388) at `0ba49d420c6c4c2ddd0643caffd21a3626fb9d10`. It is a different artifact from the published default.
