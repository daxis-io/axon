#!/usr/bin/env bash

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
verifier="$script_dir/verify_wasm_release_workflows.sh"
repo_root="$(git rev-parse --show-toplevel)"
tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

bash "$verifier"

mkdir -p "$tmpdir/repo/.github/workflows"
cp "$repo_root/.github/workflows/ci.yml" "$tmpdir/repo/.github/workflows/ci.yml"
cp "$repo_root/.github/workflows/upgrade-rehearsal.yml" "$tmpdir/repo/.github/workflows/upgrade-rehearsal.yml"
cp "$repo_root/.github/workflows/deploy-axon-web.yml" "$tmpdir/repo/.github/workflows/deploy-axon-web.yml"
printf '%s\n' '      - run: vercel build --prod' >>"$tmpdir/repo/.github/workflows/deploy-axon-web.yml"
if AXON_WASM_RELEASE_REPO_ROOT="$tmpdir/repo" bash "$verifier" >/dev/null 2>&1; then
  echo "release workflow verifier accepted a deployment rebuild" >&2
  exit 1
fi

reset_workflows() {
  cp "$repo_root/.github/workflows/ci.yml" "$tmpdir/repo/.github/workflows/ci.yml"
  cp "$repo_root/.github/workflows/upgrade-rehearsal.yml" "$tmpdir/repo/.github/workflows/upgrade-rehearsal.yml"
  cp "$repo_root/.github/workflows/deploy-axon-web.yml" "$tmpdir/repo/.github/workflows/deploy-axon-web.yml"
}

expect_rejected() {
  local description="$1"
  if AXON_WASM_RELEASE_REPO_ROOT="$tmpdir/repo" bash "$verifier" >/dev/null 2>&1; then
    echo "release workflow verifier accepted ${description}" >&2
    exit 1
  fi
}

reset_workflows
sed -i.bak 's/shipping-fork-pins, //' "$tmpdir/repo/.github/workflows/ci.yml"
expect_rejected "release qualification without shipping fork pins"

reset_workflows
sed -i.bak 's/::warning title=Release not qualified::/::notice::/' "$tmpdir/repo/.github/workflows/ci.yml"
expect_rejected "an unqualified main run reported only as a notice"

reset_workflows
sed -i.bak '/AXON_RUNTIME_BUILD_REQUIRE_CLEAN/d' "$tmpdir/repo/.github/workflows/ci.yml"
expect_rejected "a qualified build that is not bound to a clean exact commit"

reset_workflows
sed -i.bak 's/static "$QUALIFIED_COMMIT"/static/' "$tmpdir/repo/.github/workflows/deploy-axon-web.yml"
expect_rejected "a deployment that does not check the artifact's recorded commit"

reset_workflows
sed -i.bak '/PLAYWRIGHT_BASE_URL=.*npm run test:browser:production-bundle/d' "$tmpdir/repo/.github/workflows/deploy-axon-web.yml"
expect_rejected "a promotion without a successful staged query"

# Every scan of a published artifact must run as a command whose failure fails the step.
fixture_ci="$tmpdir/repo/.github/workflows/ci.yml"
scan_call='tests/security/verify_browser_dependency_guardrails.sh --shipped'
reset_workflows
scan_lines="$(grep -nF -- "bash $scan_call" "$fixture_ci" | cut -d: -f1)"
if [[ "$(wc -w <<<"$scan_lines")" -ne 3 ]]; then
  echo "expected scans of the staging candidate, SDK tarball and qualified build" >&2
  exit 1
fi
for line in $scan_lines; do
  for mutation in "s|bash $scan_call|: $scan_call|" "s|bash $scan_call|# bash $scan_call|"; do
    reset_workflows
    sed -i.bak "${line}${mutation}" "$fixture_ci"
    expect_rejected "a scan on ci.yml line $line that does not run"
  done
  reset_workflows
  last="$line"
  if [[ "$(sed -n "${line}p" "$fixture_ci")" == *'\' ]]; then last=$((line + 1)); fi
  sed -i.bak "${last}s/\$/ || true/" "$fixture_ci"
  expect_rejected "a scan on ci.yml line $line whose failure is ignored"
done

# Run the workflow's own tarball selection against zero, one and two packed tarballs.
selection="$(sed -n '/^ *sdk_tarballs=(/,/^ *sdk_tarball=/p' "$repo_root/.github/workflows/ci.yml")"
select_tarball() {
  RUNNER_TEMP="$tmpdir" bash -ec "$selection"$'\nprintf %s "$sdk_tarball"' 2>/dev/null
}
mkdir "$tmpdir/sdk-preview"
if select_tarball; then echo "a missing SDK tarball was accepted" >&2; exit 1; fi
: > "$tmpdir/sdk-preview/one.tgz"
[[ "$(select_tarball)" == "$tmpdir/sdk-preview/one.tgz" ]]
: > "$tmpdir/sdk-preview/two.tgz"
if select_tarball; then echo "an ambiguous SDK tarball was accepted" >&2; exit 1; fi

echo "WASM release workflow negative rebuild, release-state, and commit-identity coverage passed"
