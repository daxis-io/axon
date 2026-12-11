# Rerun the protected opt-in candidate gate

Run from this checkout. The defaults replay the retained original preview. For the guarded candidate, first set the [guarded replay pins](guarded-77d5c5f/README.md#rerun-the-guarded-preview). These commands use Node 25.4.0, Playwright 1.57.0, `uv`, Python 3.11 and PyArrow 22.0.0. Use the staging operator's existing Vercel login and `axon-dev` AWS profile. This replay reuses a retained preview without creating another deployment. Use an owner-only scratch directory outside the checkout and do not enable request logging.

```bash
set -euo pipefail
umask 077
root="$(pwd -P)"
proof="$(mktemp -d /tmp/axon-private-reader-rerun.XXXXXXXX)"
proof="$(cd "$proof" && pwd -P)"
case "$proof/" in "$root/"*) exit 1 ;; esac
infra="$root/infra/staging/private-editor"
export AXON_STAGING_BUILD_SOURCE="${AXON_STAGING_BUILD_SOURCE:-0ba49d420c6c4c2ddd0643caffd21a3626fb9d10}"
export AWS_PROFILE=axon-dev
ci_run="${AXON_STAGING_CI_RUN:-48705699388}"
artifact="${AXON_STAGING_ARTIFACT_ID:-16483812162}"
zip_sha256="${AXON_STAGING_ZIP_SHA256:-15a6bd4f6003df4d7f0f8758af2af36b9c6233b697b535d598932a30e53288be}"
deployment="${AXON_STAGING_DEPLOYMENT_ID:-dpl_9TXGT7fwDiht4GMXuE5iiS4D4CWF}"
export PLAYWRIGHT_BASE_URL="${PLAYWRIGHT_BASE_URL:-https://axon-private-editor-staging-bjuup63ua-daxis-tech.vercel.app}"

gh api "repos/daxis-io/axon/actions/runs/$ci_run" --jq .head_sha | rg -Fx "$AXON_STAGING_BUILD_SOURCE"
gh api "repos/daxis-io/axon/actions/artifacts/$artifact" | jq -e \
  --argjson run "$ci_run" --arg source "$AXON_STAGING_BUILD_SOURCE" --arg digest "sha256:$zip_sha256" \
  '.name == "axon-web-private-reader-staging-candidate" and .expired == false and
   .workflow_run.id == $run and .workflow_run.head_sha == $source and .digest == $digest'
gh api "repos/daxis-io/axon/actions/artifacts/$artifact/zip" > "$proof/candidate.zip"
printf '%s  %s\n' "$zip_sha256" "$proof/candidate.zip" | shasum -a 256 -c -
unzip -q "$proof/candidate.zip" -d "$proof/static"
node --experimental-strip-types --input-type=module -e 'import {verifyDist} from "./infra/staging/private-editor/deploy.mjs"; console.log(verifyDist(process.argv[1]));' "$proof/static"

export TMPDIR="$proof/tmp"
export PLAYWRIGHT_BROWSERS_PATH="$proof/browsers"
mkdir -m 700 "$TMPDIR"
(cd apps/axon-web && npm ci && npx playwright install chromium firefox webkit)
uv run --python 3.11 --with pyarrow==22.0.0 python -c 'import pyarrow; print(pyarrow.__version__)'

export AXON_STAGING_OPERATOR_DIR="$proof/operator"
mkdir -m 700 "$AXON_STAGING_OPERATOR_DIR"
install -m 600 "$HOME/.config/axon/private-editor-staging/operator.json" "$AXON_STAGING_OPERATOR_DIR/operator.json"
node "$infra/operator.mjs" tools --operator-dir "$AXON_STAGING_OPERATOR_DIR"
node "$infra/operator.mjs" bind --deployment "$deployment" \
  --operator-dir "$AXON_STAGING_OPERATOR_DIR"
test "$(node "$infra/operator.mjs" origin --operator-dir "$AXON_STAGING_OPERATOR_DIR")" = "$PLAYWRIGHT_BASE_URL"

export AXON_STAGING_VERIFICATION_FILE="$proof/verification.json"
node "$infra/verify.mjs" --origin "$PLAYWRIGHT_BASE_URL" \
  --expect-commit 48e09d9bd5f820b47ffe900643503d5dfa83239c --receipt "$AXON_STAGING_VERIFICATION_FILE" \
  --operator-dir "$AXON_STAGING_OPERATOR_DIR" > "$proof/verification-result.json"
export AXON_STAGING_VERIFICATION_SHA256="$(jq -er .sha256 "$proof/verification-result.json")"
echo "$AXON_STAGING_VERIFICATION_SHA256  $AXON_STAGING_VERIFICATION_FILE" | shasum -a 256 -c -

export AXON_PRIVATE_TABLE=axon_staging.analytics.orders
export AXON_PRIVATE_CONTROL="$infra/control.mjs"
export AXON_PRIVATE_SESSION_FILE="$proof/session.json"
export AXON_DEPLOYMENT_COOKIE_FILE="$proof/deployment-cookies.json"
export AXON_RECEIPTS="$proof/browser"
export AXON_RETAIN_STAGING_FIXTURE_IPC=1
export UV_OFFLINE=1
unset VERCEL_AUTOMATION_BYPASS_SECRET DEBUG PWDEBUG NODE_DEBUG SSLKEYLOGFILE
revoke_trial() {
  if [[ ! -f "$AXON_PRIVATE_SESSION_FILE" ]]; then
    return 0
  fi
  if node "$infra/operator.mjs" revoke --session-file "$AXON_PRIVATE_SESSION_FILE" \
      --operator-dir "$AXON_STAGING_OPERATOR_DIR" > "$proof/revocation.json" &&
      jq -e '.revoked == true and .status == 200' "$proof/revocation.json" >/dev/null; then
    unlink "$AXON_PRIVATE_SESSION_FILE"
    unlink "$AXON_DEPLOYMENT_COOKIE_FILE"
    unlink "$AXON_STAGING_OPERATOR_DIR/operator.json"
  else
    echo "Unconfirmed revocation. Owner-only recovery files retained in $proof" >&2
    return 1
  fi
}
trap 'revoke_trial || exit 1' EXIT
node "$infra/operator.mjs" login --scope table --ttl-seconds 1800 \
  --session-file "$AXON_PRIVATE_SESSION_FILE" --deployment-cookie-file "$AXON_DEPLOYMENT_COOKIE_FILE" \
  --operator-dir "$AXON_STAGING_OPERATOR_DIR" >/dev/null
(cd apps/axon-web && node --experimental-strip-types tests/private-delta/hosted.mjs --staging-test-broker)
runs=("$AXON_RECEIPTS"/hosted-staging-test-broker-*)
test "${#runs[@]}" -eq 1
python3 apps/axon-web/tests/private-delta/summarize_hosted.py "${runs[0]}" \
  "$(git rev-parse HEAD)" "$AXON_STAGING_VERIFICATION_SHA256" > "$proof/hosted.json"
```

The newly computed verifier digest is a transport pin passed to the hosted runner. It is not an independent attestation. The verifier checks the provider-bound origin and the bytes against the checked-in artifact manifest before issuing its temporary sessions. The hosted runner repeats the bundle checks before loading the trial session.

Do not copy operator, cookie or session files to evidence. The optional capture retains only the exact known v6/v7 synthetic streams after the in-process checker passes. If the verifier or trial cannot confirm revocation, keep the owner-only scratch for recovery instead of deleting it.

Focused offline controls run both the historical and candidate pins against the same test file set.

```bash
tests=(infra/staging/private-editor/test/*.test.mjs apps/axon-web/tests/private-delta/{hosted-authority,uc-read,package-contract}.test.mjs)
env -u AXON_STAGING_BUILD_SOURCE node --experimental-strip-types --test "${tests[@]}"
AXON_STAGING_BUILD_SOURCE=0ba49d420c6c4c2ddd0643caffd21a3626fb9d10 node --experimental-strip-types --test "${tests[@]}"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s apps/axon-web/tests/private-delta -p test_summarize_hosted.py
```
