# Reproduce the combined staging rehearsal

The editor and the qualification tools have separate Git revisions. The same operator checkout runs the deployer, HTTP verifier, control adapter and three-browser runner. The historical #175 manifest remains the default. Set the complete combined source SHA explicitly for this trial.

## Reconstruct the source

Run from a clone that can fetch the evidence branch. Choose new worktree paths. Keep build logs and receipts outside the candidate checkout so the runtime records a clean source.

```sh
set -eu
git fetch origin refs/heads/qualification/combined-private-staging-receipts
app=cdaefab1ea2a36c5450761193e3dafd47b1d8b85
tools=882063d52744837c16571e862345bdf520a67d64
expected=2bad871da4833d32febabb0e2a9df0f2f62ad552
test "$(git merge-tree --write-tree 51992f6d8a8e683f9893254b83addad61646d629 c361766a560bb93c04436a5bcf319d97097ca71a)" = "$expected"
test "$(git rev-parse "$app^{tree}")" = "$expected"
proof=$(mktemp -d)
candidate="$proof/candidate"
runner="$proof/tools"
git worktree add --detach "$candidate" "$app"
git worktree add --detach "$runner" "$tools"
export AXON_STAGING_BUILD_SOURCE="$app"
```

The measured build used Node 25.4.0, npm 11.7.0 and the reviewed #175 retained default-reader bindgen outputs. Copy the four generated files into the candidate's ignored `apps/axon-web/src/wasm/` directory. The JS and WASM input checks below identify the exact pair. The connector facade comes from the candidate's tracked #174 package. A cold build can use the repository production build, subject to the same manifest check.

```sh
cd "$candidate/apps/axon-web"
npm ci
test "$(shasum -a 256 src/wasm/axon_web_wasm.js | cut -d' ' -f1)" = 3e1174d2bee6d023f76e8ac9471743fa41f6968bc441a25dda5e4e1afa417a1b
test "$(shasum -a 256 src/wasm/axon_web_wasm_bg.wasm | cut -d' ' -f1)" = a364659b9f0eac1c379ac623c6af04f8c1821cc25d3c7287263aa695720c4544
test -z "$(git status --porcelain --untracked-files=all)"
npm run build:fixture
npm exec -- tsc --noEmit
env -u AXON_RUNTIME_BUILD_RESOLVED_COMMIT -u AXON_RUNTIME_BUILD_RESOLVED_DIRTY VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS=enabled npm exec -- vite build
bash scripts/verify-build-output.sh dist
node scripts/browser-runtime-build.ts verify dist "$app"
cd "$runner"
node --input-type=module -e 'import {verifyDist} from "./infra/staging/private-editor/deploy.mjs"; console.log(verifyDist(process.argv[1]))' "$candidate/apps/axon-web/dist"
(cd apps/axon-web && npm ci)
```

## Deployment and browser gates

For an existing verified deployment of this exact candidate, reuse its separate operator directory and verification receipt and start at the browser commands. Each genuinely new preview requires a fresh operator directory, output directory and verification. The session and outer cookie belong to the resulting immutable deployment. The example uses the already provisioned project and fixture. The deployer verifies the existing bound preview and refuses a reconciliation or retirement plan in combined mode.

```sh
umask 077
export AWS_PROFILE=axon-dev
export AXON_STAGING_OPERATOR_DIR="$proof/operator"
prior="$HOME/.config/axon/private-editor-staging"
infra="$runner/infra/staging/private-editor"
stack=axon-private-editor-stg-20261206t2024z
mkdir -m 700 "$AXON_STAGING_OPERATOR_DIR"
node "$infra/operator.mjs" origin --operator-dir "$prior"
for file in operator.json tools.json binding.json; do
  install -m 600 "$prior/$file" "$AXON_STAGING_OPERATOR_DIR/$file"
done
aws sts get-caller-identity --region us-east-2 >/dev/null
node "$infra/deploy.mjs" --stack "$stack" --dist "$candidate/apps/axon-web/dist" --out "$proof/prebuilt" --operator-dir "$AXON_STAGING_OPERATOR_DIR"
export PLAYWRIGHT_BASE_URL="$(node "$infra/operator.mjs" origin --operator-dir "$AXON_STAGING_OPERATOR_DIR")"
export AXON_STAGING_VERIFICATION_FILE="$AXON_STAGING_OPERATOR_DIR/verification.json"
node "$infra/verify.mjs" --origin "$PLAYWRIGHT_BASE_URL" --expect-commit "$tools" --receipt "$AXON_STAGING_VERIFICATION_FILE" --operator-dir "$AXON_STAGING_OPERATOR_DIR"
```

Confirm the receipt SHA-256 printed by the verifier against the independently retained receipt digest for that deployment. Set `expected_verification` to that value. Use a fresh protected session for the browser trial.

```sh
: "${expected_verification:?set the independently confirmed verification digest}"
test "$(shasum -a 256 "$AXON_STAGING_VERIFICATION_FILE" | cut -d' ' -f1)" = "$expected_verification"
export AXON_STAGING_VERIFICATION_SHA256="$expected_verification"
export AXON_PRIVATE_TABLE=axon_staging.analytics.orders
export AXON_PRIVATE_CONTROL="$infra/control.mjs"
export AXON_DEPLOYMENT_COOKIE_FILE="$AXON_STAGING_OPERATOR_DIR/deployment-cookies.json"
export AXON_PRIVATE_SESSION_FILE="$AXON_STAGING_OPERATOR_DIR/session.json"
export AXON_RECEIPTS="$proof/browser"
unset VERCEL_AUTOMATION_BYPASS_SECRET
node "$infra/operator.mjs" login --scope table --operator-dir "$AXON_STAGING_OPERATOR_DIR"
cd "$runner/apps/axon-web"
npm run test:browser:private-delta:hosted -- --staging-test-broker
# Use the unique run directory under AXON_RECEIPTS containing the three JSON files.
python3 tests/private-delta/summarize_hosted.py "$run_directory" "$tools" "$expected_verification"
```

## Compare the eventual integration

Fetch the reviewed integration commit into the clone when it exists. Supply its full SHA as `merged`. This checks the entire tree, independent of whether the PRs land through merge commits, squash, or cherry-pick. A changed tree needs its own build identity and qualification.

```sh
: "${merged:?supply the immutable integrated commit SHA}"
actual=$(git rev-parse --verify "$merged^{tree}")
expected=$(git merge-tree --write-tree 51992f6d8a8e683f9893254b83addad61646d629 c361766a560bb93c04436a5bcf319d97097ca71a)
git diff --stat "$expected" "$actual"
test "$actual" = "$expected"
```
