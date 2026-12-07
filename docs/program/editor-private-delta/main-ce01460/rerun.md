# Reproduce the ce01460 staging rehearsal

Run the blocks in the same Bash shell from an Axon clone. This uses a fresh app worktree and the exact operator revision used for the trial. The two named parents suffice to reproduce the local merge commit, including its original timestamp. The report branch is based on #183.

```bash
set -euo pipefail
umask 077
repo=$(git rev-parse --show-toplevel)
proof=$(mktemp -d)
main=ce014604fcdd717f2a8bc001ec568478e17ad0c8
stack_head=274db6767dc4bda4db7a3643e93faebc1a7a95c1
fixture=8d52f15dfd303e1dec500afc5fd4d3cc29d414e2
tools=39752e8b3748fc4f1526d24ebed4a9379bc3ced7
expected=5f550a42dc8f20295c504dc3f38d81eaaf2fcc12
git fetch origin "$main" "$stack_head" "$tools" "$fixture"
git merge-base --is-ancestor c361766a560bb93c04436a5bcf319d97097ca71a "$stack_head"
git merge-base --is-ancestor 8205d4b15eb11560ac0651078c31ee45a5987c18 "$stack_head"
tree=$(git merge-tree --write-tree "$main" "$stack_head")
test "$tree" = f309ee758b02153ca9f5681d6216f17b0c6948d4
app=$(GIT_AUTHOR_NAME='Ethan Urbanski' GIT_COMMITTER_NAME='Ethan Urbanski' \
  GIT_AUTHOR_EMAIL='ethan@urbanskitech.com' GIT_COMMITTER_EMAIL='ethan@urbanskitech.com' \
  GIT_AUTHOR_DATE='1796614658 -0500' GIT_COMMITTER_DATE='1796614658 -0500' \
  git -c commit.gpgsign=false commit-tree "$tree" -p "$main" -p "$stack_head" \
    -m 'Rehearse the private editor stack on ce01460' \
    -m 'Co-authored-by: omnigent <noreply@omnigent.ai>')
test "$app" = "$expected"
candidate="$repo/.worktrees/private-reader-rerun-$(basename "$proof")"
runner="$candidate-tools"
git worktree add --detach "$candidate" "$app"
git worktree add --detach "$runner" "$tools"
export AXON_STAGING_BUILD_SOURCE="$app"
```

Use Node 25.4.0 and npm 11.7.0 for the measured build. Main CI retained the four normal, stripped wasm-bindgen outputs in artifact 16020398163. The release-prebuilt job has a separate WASM digest. The following checks bind the measured build to the size-report job's complete generated set.

```bash
cd "$candidate"
git diff --exit-code "$main" "$app" -- .cargo Cargo.toml Cargo.lock rust-toolchain.toml wasm-stack.lock.toml \
  crates apps/axon-web/Cargo.toml ':(glob)apps/axon-web/**/*.rs' tests/perf/report_datafusion_wasm_size.sh
gh api repos/daxis-io/axon/actions/artifacts/16020398163/zip > "$proof/inputs.zip"
echo "c2e02fbe56a84fe88649ce411964dc38ff43c0692060651c2d82553207c1aed8  $proof/inputs.zip" | shasum -a 256 -c -
cd apps/axon-web
npm ci
mkdir -p src/wasm
for f in axon_web_wasm.js axon_web_wasm.d.ts axon_web_wasm_bg.wasm axon_web_wasm_bg.wasm.d.ts; do
  unzip -p "$proof/inputs.zip" "axon-web-wasm/$f" > "src/wasm/$f"
done
test -z "$(git status --porcelain --untracked-files=all)"
npm run build:fixture
npm exec -- tsc --noEmit
env -u AXON_RUNTIME_BUILD_RESOLVED_COMMIT -u AXON_RUNTIME_BUILD_RESOLVED_DIRTY \
  VITE_AXON_BFF_AUTH_SERVICE_CONNECTORS=enabled npm exec -- vite build
bash scripts/verify-build-output.sh dist
node scripts/browser-runtime-build.ts verify dist "$app"
cd "$runner"
node --input-type=module -e 'import {verifyDist} from "./infra/staging/private-editor/deploy.mjs"; console.log(verifyDist(process.argv[1]))' "$candidate/apps/axon-web/dist"
(cd apps/axon-web && npm ci)
```

The local gates use the installed Playwright engines, MinIO and uv. The hosted gates use the same reviewed AWS stack, protected Vercel project, synthetic table and CLI binding as #189.

```bash
(cd "$candidate" && env -u AXON_STAGING_BUILD_SOURCE node --test infra/staging/private-editor/test/*.test.mjs apps/axon-web/tests/private-delta/{hosted-authority,uc-read}.test.mjs)
(cd "$candidate/apps/axon-web" && AXON_RECEIPTS="$proof/loopback" npm run test:browser:private-delta)
(cd "$candidate/apps/axon-web" && env -u PLAYWRIGHT_BASE_URL npm run test:browser:production-bundle)
```

For another run against the retained preview, point `AXON_STAGING_OPERATOR_DIR` at its existing owner-only directory. For an authorized new preview only, run this block first. It preserves the previous preview and uses the existing fixture.

```bash
cd "$runner"
export AWS_PROFILE=axon-dev
infra="$runner/infra/staging/private-editor"
prior="$HOME/.config/axon/private-editor-staging"
export AXON_STAGING_OPERATOR_DIR="$proof/operator"
mkdir -m 700 "$AXON_STAGING_OPERATOR_DIR"
node "$infra/operator.mjs" origin --operator-dir "$prior"
for f in operator.json tools.json binding.json; do
  install -m 600 "$prior/$f" "$AXON_STAGING_OPERATOR_DIR/$f"
done
node "$infra/deploy.mjs" --stack axon-private-editor-stg-20261206t2024z \
  --dist "$candidate/apps/axon-web/dist" --out "$proof/prebuilt" --operator-dir "$AXON_STAGING_OPERATOR_DIR"
```

Run a fresh HTTP verification and compare the verifier's printed digest with the actual file before logging in. The verifier checks provider binding, the entire served dist and the live S3 inventory.

```bash
export AWS_PROFILE=axon-dev
infra="$runner/infra/staging/private-editor"
export PLAYWRIGHT_BASE_URL="$(node "$infra/operator.mjs" origin --operator-dir "$AXON_STAGING_OPERATOR_DIR")"
export AXON_STAGING_VERIFICATION_FILE="$proof/verification.json"
node "$infra/verify.mjs" --origin "$PLAYWRIGHT_BASE_URL" --expect-commit "$tools" \
  --receipt "$AXON_STAGING_VERIFICATION_FILE" --operator-dir "$AXON_STAGING_OPERATOR_DIR" > "$proof/verification-result.json"
export AXON_STAGING_VERIFICATION_SHA256="$(jq -er '.sha256' "$proof/verification-result.json")"
test "$(shasum -a 256 "$AXON_STAGING_VERIFICATION_FILE" | cut -d' ' -f1)" = "$AXON_STAGING_VERIFICATION_SHA256"
export AXON_PRIVATE_TABLE=axon_staging.analytics.orders AXON_PRIVATE_CONTROL="$infra/control.mjs"
export AXON_DEPLOYMENT_COOKIE_FILE="$AXON_STAGING_OPERATOR_DIR/deployment-cookies.json"
export AXON_PRIVATE_SESSION_FILE="$AXON_STAGING_OPERATOR_DIR/session.json" AXON_RECEIPTS="$proof/browser"
unset VERCEL_AUTOMATION_BYPASS_SECRET
node "$infra/operator.mjs" login --scope table --operator-dir "$AXON_STAGING_OPERATOR_DIR"
(cd "$runner/apps/axon-web" && npm run test:browser:private-delta:hosted -- --staging-test-broker)
runs=("$AXON_RECEIPTS"/hosted-staging-test-broker-*)
test "${#runs[@]}" -eq 1
python3 "$runner/apps/axon-web/tests/private-delta/summarize_hosted.py" "${runs[0]}" "$tools" "$AXON_STAGING_VERIFICATION_SHA256" > "$proof/hosted.json"
node "$infra/operator.mjs" revoke --session-file "$AXON_PRIVATE_SESSION_FILE" --operator-dir "$AXON_STAGING_OPERATOR_DIR"
```
