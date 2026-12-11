# Rerun the protected opt-in candidate gate

Start in the Axon checkout with runner commit `b8d1984ee6c1f7eb9bafdfa73394c38c41a9838e`. These commands use Node 25.4.0, Playwright 1.57.0, `uv`, Python 3.11 and PyArrow 22.0.0. Use the staging operator's existing Vercel login and `axon-dev` AWS profile. No new provider resources are needed to rerun against the retained preview. Keep scratch paths private and do not enable request logging.

```bash
set -euo pipefail
umask 077
root="$PWD"
mkdir -p target
proof="$(mktemp -d "$root/target/private-reader-rerun.XXXXXXXX")"
infra="$root/infra/staging/private-editor"
export AXON_STAGING_BUILD_SOURCE=0ba49d420c6c4c2ddd0643caffd21a3626fb9d10
export AWS_PROFILE=axon-dev

gh api repos/daxis-io/axon/actions/runs/48705699388 --jq .head_sha | grep -Fx "$AXON_STAGING_BUILD_SOURCE"
gh api repos/daxis-io/axon/actions/artifacts/16483812162/zip > "$proof/candidate.zip"
echo "15a6bd4f6003df4d7f0f8758af2af36b9c6233b697b535d598932a30e53288be  $proof/candidate.zip" | shasum -a 256 -c -
unzip -q "$proof/candidate.zip" -d "$proof/static"
node --input-type=module -e 'import {verifyDist} from "./infra/staging/private-editor/deploy.mjs"; console.log(verifyDist(process.argv[1]));' "$proof/static"

export TMPDIR="$proof/tmp"
export PLAYWRIGHT_BROWSERS_PATH="$proof/browsers"
mkdir -m 700 "$TMPDIR"
(cd apps/axon-web && npm ci && npx playwright install chromium firefox webkit)
uv run --python 3.11 --with pyarrow==22.0.0 python -c 'import pyarrow; print(pyarrow.__version__)'

export AXON_STAGING_OPERATOR_DIR="$proof/operator"
mkdir -m 700 "$AXON_STAGING_OPERATOR_DIR"
install -m 600 "$HOME/.config/axon/private-editor-staging/operator.json" "$AXON_STAGING_OPERATOR_DIR/operator.json"
node "$infra/operator.mjs" tools --operator-dir "$AXON_STAGING_OPERATOR_DIR"
node "$infra/operator.mjs" bind --deployment dpl_9TXGT7fwDiht4GMXuE5iiS4D4CWF \
  --operator-dir "$AXON_STAGING_OPERATOR_DIR"
export PLAYWRIGHT_BASE_URL=https://axon-private-editor-staging-bjuup63ua-daxis-tech.vercel.app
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
export UV_OFFLINE=1
unset VERCEL_AUTOMATION_BYPASS_SECRET DEBUG PWDEBUG NODE_DEBUG SSLKEYLOGFILE
revoke_trial() {
  if [[ -f "$AXON_PRIVATE_SESSION_FILE" ]]; then
    node "$infra/operator.mjs" revoke --session-file "$AXON_PRIVATE_SESSION_FILE" \
      --operator-dir "$AXON_STAGING_OPERATOR_DIR" > "$proof/revocation.json"
    jq -e '.revoked == true and .status == 200' "$proof/revocation.json"
  fi
}
trap revoke_trial EXIT
node "$infra/operator.mjs" login --scope table --ttl-seconds 1800 \
  --session-file "$AXON_PRIVATE_SESSION_FILE" --deployment-cookie-file "$AXON_DEPLOYMENT_COOKIE_FILE" \
  --operator-dir "$AXON_STAGING_OPERATOR_DIR" >/dev/null
(cd apps/axon-web && npm run test:browser:private-delta:hosted -- --staging-test-broker)
runs=("$AXON_RECEIPTS"/hosted-staging-test-broker-*)
test "${#runs[@]}" -eq 1
python3 apps/axon-web/tests/private-delta/summarize_hosted.py "${runs[0]}" \
  "$(git rev-parse HEAD)" "$AXON_STAGING_VERIFICATION_SHA256" > "$proof/hosted.json"
```

Use a fresh output directory per trial. The only publishable trial outputs are the redacted HTTP verifier receipt, hosted runner receipts and their summary, and revocation status. Do not copy operator, cookie or session files to evidence.

Focused offline controls run both the historical and candidate pins against the same test file set.

```bash
tests=(infra/staging/private-editor/test/*.test.mjs apps/axon-web/tests/private-delta/{hosted-authority,uc-read}.test.mjs)
env -u AXON_STAGING_BUILD_SOURCE node --test "${tests[@]}"
AXON_STAGING_BUILD_SOURCE=0ba49d420c6c4c2ddd0643caffd21a3626fb9d10 node --test "${tests[@]}"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s apps/axon-web/tests/private-delta -p test_summarize_hosted.py
```
