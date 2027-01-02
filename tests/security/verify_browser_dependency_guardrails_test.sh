#!/usr/bin/env bash

set -euo pipefail

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

tree_file="$tmpdir/tree.txt"
artifact="$tmpdir/browser_engine_worker.wasm"
package_file="$tmpdir/package.json"
wasm_magic='\0asm\1\0\0\0'
printf "${wasm_magic}browser-safe artifact" > "$artifact"
printf '{"dependencies":{}}\n' > "$package_file"

printf 'browser-engine-worker v0.1.0\nopendal v0.50.0\n' > "$tree_file"

if AXON_BROWSER_WORKER_TREE_FILE="$tree_file" \
  AXON_BROWSER_PACKAGE_FILES="$package_file" \
  bash tests/security/verify_browser_dependency_guardrails.sh "$artifact"
then
  echo "expected denylisted dependency to be rejected" >&2
  exit 1
fi

printf '{"dependencies":{"@aws-sdk/client-s3":"3.0.0"}}\n' > "$package_file"
printf 'browser-engine-worker v0.1.0\nbrowser-sdk v0.1.0\n' > "$tree_file"

if AXON_BROWSER_WORKER_TREE_FILE="$tree_file" \
  AXON_BROWSER_PACKAGE_FILES="$package_file" \
  bash tests/security/verify_browser_dependency_guardrails.sh "$artifact"
then
  echo "expected denylisted browser package to be rejected" >&2
  exit 1
fi

printf '{"dependencies":{}}\n' > "$package_file"
printf "${wasm_magic}service_account private_key" > "$artifact"

if AXON_BROWSER_WORKER_TREE_FILE="$tree_file" \
  AXON_BROWSER_PACKAGE_FILES="$package_file" \
  bash tests/security/verify_browser_dependency_guardrails.sh "$artifact"
then
  echo "expected secret-like artifact marker to be rejected" >&2
  exit 1
fi

printf "${wasm_magic}browser-safe artifact" > "$artifact"
printf 'browser-engine-worker v0.1.0\nbrowser-sdk v0.1.0\n' > "$tree_file"

AXON_BROWSER_WORKER_TREE_FILE="$tree_file" \
  AXON_BROWSER_PACKAGE_FILES="$package_file" \
  bash tests/security/verify_browser_dependency_guardrails.sh "$artifact" >/dev/null

# --shipped scans the WASM inside built static directories and packed npm tarballs.
dist="$tmpdir/dist"
pack_root="$tmpdir/pack"
tarball="$tmpdir/engine.tgz"
wasm_name='axon_web_wasm_bg-abc123.wasm'
mkdir -p "$dist/assets" "$pack_root/package/assets"

# Writes the same module, with the given payload, to the dist and the tarball.
write_shipped() {
  printf "${wasm_magic}%s" "$1" > "$dist/assets/$wasm_name"
  cp "$dist/assets/$wasm_name" "$pack_root/package/assets/$wasm_name"
  tar -czf "$tarball" -C "$pack_root" package
}

scan_shipped() {
  AXON_BROWSER_WORKER_TREE_FILE="$tree_file" \
    AXON_BROWSER_PACKAGE_FILES="$package_file" \
    bash tests/security/verify_browser_dependency_guardrails.sh --shipped "$@" > "$tmpdir/output.txt" 2>&1
}

# The expected message proves the scan failed for the planted reason and not for another one.
expect_rejected() {
  local message="$1"
  shift
  if scan_shipped "$@"; then
    echo "expected --shipped to fail with: $message" >&2
    exit 1
  fi
  if ! grep -Fq -- "$message" "$tmpdir/output.txt"; then
    echo "--shipped failed without the expected message: $message" >&2
    cat "$tmpdir/output.txt" >&2
    exit 1
  fi
}

clean_tree='axon-web-wasm v0.1.0 (/repo/apps/axon-web)\nserde v1.0.0\n'
printf "$clean_tree" > "$tree_file"
# Names that only resemble denied crates must pass.
write_shipped '/registry/src/index/object_store-0.13.2/src/lib.rs my_opendal::x /opendalish-1.0.0/src'
if ! scan_shipped "$dist" "$tarball"; then
  echo "expected a clean dist and tarball to pass" >&2
  cat "$tmpdir/output.txt" >&2
  exit 1
fi
digest="$(shasum -a 256 < "$dist/assets/$wasm_name")"
for scanned in "$dist/assets/$wasm_name" "$tarball:package/assets/$wasm_name"; do
  grep -Fq -- "$scanned bytes=$(wc -c < "$dist/assets/$wasm_name" | tr -d '[:space:]') sha256=${digest%% *}" "$tmpdir/output.txt"
done
grep -Fq '2 shipped target(s) hold identical WASM bytes' "$tmpdir/output.txt"

# Denied dependencies, in the graph and in the packaged bytes.
printf "${clean_tree}aws-sdk-s3 v1.0.0\n" > "$tree_file"
expect_rejected 'denylisted dependency detected' "$dist" "$tarball"
printf '' > "$tree_file"
expect_rejected 'dependency graph does not contain axon-web-wasm' "$dist" "$tarball"
printf 'browser-engine-worker v0.1.0\n' > "$tree_file"
expect_rejected 'dependency graph does not contain axon-web-wasm' "$dist" "$tarball"
printf "$clean_tree" > "$tree_file"
for planted in \
  '/registry/src/index/opendal-0.50.0/src/lib.rs' \
  '/registry/src/index/aws-sdk-s3-1.0.0/src/lib.rs' \
  '/git/checkouts/jsonwebtoken-0123456789abcdef/abc1234/src/lib.rs' \
  'event google_cloud_storage::client'; do
  write_shipped "$planted"
  expect_rejected 'denylisted crate detected in artifact' "$dist" "$tarball"
done

# Secret markers are joined at run time so this file never holds one that a secret scanner would flag.
for parts in 'AWS_SECRET ACCESS_KEY' 'GOOGLE_APPLICATION CREDENTIALS' 'private key'; do
  write_shipped "config ${parts/ /_}=fake"
  expect_rejected 'secret-like marker detected in artifact' "$dist" "$tarball"
done

# A marker found only in the tarball must not hide behind a clean dist.
printf "${wasm_magic}clean" > "$dist/assets/$wasm_name"
expect_rejected 'differs from the WASM in' "$dist" "$tarball"

# Missing, ambiguous and unreadable artifacts.
write_shipped 'clean'
expect_rejected 'usage:'
expect_rejected 'missing artifact' "$tmpdir/absent"
expect_rejected 'missing artifact' "$dist" "$tmpdir/absent.tgz"
mkdir "$tmpdir/empty"
expect_rejected 'expected exactly one WASM file' "$tmpdir/empty"
tar -czf "$tmpdir/empty.tgz" -C "$tmpdir" empty
expect_rejected 'expected exactly one WASM file' "$dist" "$tmpdir/empty.tgz"
cp "$dist/assets/$wasm_name" "$dist/second.wasm"
expect_rejected 'expected exactly one WASM file' "$dist" "$tarball"
rm "$dist/second.wasm"
printf 'not a tarball' > "$tmpdir/corrupt.tgz"
expect_rejected 'cannot list' "$dist" "$tmpdir/corrupt.tgz"
: > "$dist/assets/$wasm_name"
expect_rejected 'is not a version 1 WebAssembly module' "$dist"

# A failing tool is an error, not an absence of matches.
write_shipped 'clean'
package_file="$tmpdir/absent-package.json"
expect_rejected 'grep exited with status' "$dist" "$tarball"
package_file="$tmpdir/package.json"
mkdir "$tmpdir/bin"
printf '#!/bin/sh\nexit 101\n' > "$tmpdir/bin/cargo"
chmod +x "$tmpdir/bin/cargo"
if PATH="$tmpdir/bin:$PATH" AXON_BROWSER_PACKAGE_FILES="$package_file" \
  bash tests/security/verify_browser_dependency_guardrails.sh --shipped "$dist" "$tarball" >/dev/null 2>&1
then
  echo "expected a cargo tree failure to fail the check" >&2
  exit 1
fi

echo "browser dependency guardrail regression coverage passed"
