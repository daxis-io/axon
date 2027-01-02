#!/usr/bin/env bash

set -euo pipefail

tmpdir="$(mktemp -d)"
trap 'rm -rf "$tmpdir"' EXIT

guardrails=tests/security/verify_browser_dependency_guardrails.sh
tree_file="$tmpdir/tree.txt"
artifact="$tmpdir/browser_engine_worker.wasm"
package_file="$tmpdir/package.json"
output="$tmpdir/output.txt"

# fixture.py wasm <path> <payload>: a valid module holding the payload in a custom section.
# fixture.py tar <path> <member>=<file | @link-target>...: an npm-shaped ustar archive.
cat > "$tmpdir/fixture.py" <<'PY'
import sys, tarfile

kind, path, *args = sys.argv[1:]
if kind == "wasm":
    body = b"\x07fixture" + args[0].encode()
    assert len(body) < 16384
    size = bytes([len(body) & 0x7F | 0x80, len(body) >> 7])
    open(path, "wb").write(b"\0asm\1\0\0\0\0" + size + body)
else:
    with tarfile.open(path, "w:gz", format=tarfile.USTAR_FORMAT) as archive:
        for member in args:
            name, source = member.split("=", 1)
            info = tarfile.TarInfo(name)
            if source.startswith("@"):
                info.type, info.linkname = tarfile.SYMTYPE, source[1:]
                archive.addfile(info)
            else:
                info.size = len(open(source, "rb").read())
                archive.addfile(info, open(source, "rb"))
PY
fixture() {
  python3 -I "$tmpdir/fixture.py" "$@"
}

# Runs the rest of the arguments. The expected message proves it failed for the planted reason.
expect_rejected() {
  local message="$1"
  shift
  if "$@" > "$output" 2>&1; then
    echo "expected a failure with: $message" >&2
    exit 1
  fi
  if ! grep -Fq -- "$message" "$output"; then
    echo "failed without the expected message: $message" >&2
    cat "$output" >&2
    exit 1
  fi
}

expect_passed() {
  if ! "$@" > "$output" 2>&1; then
    echo "expected a pass: $*" >&2
    cat "$output" >&2
    exit 1
  fi
}

# One artifact, as CI scans the legacy worker.
scan_one() {
  AXON_BROWSER_WORKER_TREE_FILE="$tree_file" AXON_BROWSER_PACKAGE_FILES="$package_file" \
    bash "$guardrails" "$artifact"
}

fixture wasm "$artifact" 'browser-safe artifact'
printf '{"dependencies":{}}\n' > "$package_file"
printf 'browser-engine-worker v0.1.0\nbrowser-sdk v0.1.0\n' > "$tree_file"
expect_passed scan_one

printf 'browser-engine-worker v0.1.0\nopendal v0.50.0\n' > "$tree_file"
expect_rejected 'denylisted dependency detected' scan_one
printf 'browser-engine-worker v0.1.0\nbrowser-sdk v0.1.0\n' > "$tree_file"

printf '{"dependencies":{"@aws-sdk/client-s3":"3.0.0"}}\n' > "$package_file"
expect_rejected 'denylisted browser package detected' scan_one
rm "$package_file"
expect_rejected 'no such file' scan_one
printf '{"dependencies":{}}\n' > "$package_file"

# Secret markers are joined at run time so this file never holds one that a secret scanner would flag.
for parts in 'service account' 'private key'; do
  fixture wasm "$artifact" "${parts/ /_}"
  expect_rejected 'secret-like marker detected in artifact' scan_one
done
rm "$artifact"
expect_rejected 'no such file' scan_one

# Blank overrides mean the defaults, so they must not switch off the browser package denylist.
repo="$tmpdir/repo"
default_artifact=target/wasm32-unknown-unknown/release/browser_engine_worker.wasm
mkdir -p "$repo/apps/axon-web" "$repo/$(dirname "$default_artifact")"
fixture wasm "$repo/$default_artifact" 'browser-safe artifact'
guardrails_path="$PWD/$guardrails"
scan_defaults() {
  local package_files="$1"
  shift
  (cd "$repo" && AXON_BROWSER_DEPENDENCY_PACKAGE='' AXON_BROWSER_WORKER_TREE_FILE="$tree_file" \
    AXON_BROWSER_PACKAGE_FILES="$package_files" bash "$guardrails_path" "$@")
}
printf '{}\n' > "$repo/apps/axon-web/package-lock.json"
for package_files in '' $' \t\n'; do
  printf '{"dependencies":{"@aws-sdk/client-s3":"3.0.0"}}\n' > "$repo/apps/axon-web/package.json"
  expect_rejected 'denylisted browser package detected' scan_defaults "$package_files"
  expect_rejected 'denylisted browser package detected' scan_defaults "$package_files" "$default_artifact"
  printf '{"dependencies":{}}\n' > "$repo/apps/axon-web/package.json"
  expect_passed scan_defaults "$package_files"
  expect_passed scan_defaults "$package_files" ''
done

# --shipped resolves the graph itself, so a stand-in cargo supplies it.
mkdir "$tmpdir/bin"
cat > "$tmpdir/bin/cargo" <<'SH'
#!/bin/sh
# CI sets CARGO_TERM_COLOR=always, so the scan must ask for plain output.
[ "$*" = "tree -p axon-web-wasm --target wasm32-unknown-unknown --locked --prefix none --color never" ] || exit 64
/bin/cat "$FAKE_TREE"
exit "${FAKE_CARGO_STATUS:-0}"
SH
chmod +x "$tmpdir/bin/cargo"

dist="$tmpdir/dist"
tarball="$tmpdir/engine.tgz"
wasm_name='axon_web_wasm_bg-abc_1-23.wasm'
built="$dist/assets/$wasm_name"
packed="package/assets/$wasm_name"
mkdir -p "$dist/assets"

scan_shipped() {
  PATH="$tmpdir/bin:$PATH" FAKE_TREE="$tree_file" bash "$guardrails" --shipped "$@"
}

# Writes the same module to the dist and the tarball.
write_shipped() {
  fixture wasm "$built" "$1"
  fixture tar "$tarball" "package/package.json=$package_file" "$packed=$built"
}

clean_tree='axon-web-wasm v0.1.0 (/repo/apps/axon-web)\nserde v1.0.0 (proc-macro) (*)\n'
printf "$clean_tree" > "$tree_file"
# Names that only resemble denied crates must pass.
write_shipped '/registry/src/index/object_store-0.13.2/src/lib.rs my_opendal::x /opendalish-1.0.0/src'
expect_passed scan_shipped "$dist" "$tarball"
digest="$(shasum -a 256 < "$built")"
for scanned in "$built" "$tarball:$packed"; do
  grep -Fq -- "$scanned bytes=$(wc -c < "$built" | tr -d '[:space:]') sha256=${digest%% *}" "$output"
done
grep -Fq '2 shipped target(s) hold identical WASM bytes' "$output"

# Denied dependencies, in the graph and in the packaged bytes.
printf "${clean_tree}aws-sdk-s3 v1.0.0\n" > "$tree_file"
expect_rejected 'denylisted dependency detected' scan_shipped "$dist" "$tarball"

# Native dependencies: known names, and any -sys package that is not listed as pure Rust.
for native in ring cmake zstd-sys brand-new-sys not-js-sys; do
  printf "${clean_tree}$native v1.0.0\n" > "$tree_file"
  expect_rejected "$native v1.0.0" scan_shipped "$dist"
  grep -Fq 'native dependency detected' "$output"
done
printf "${clean_tree}cc v1.0.0\njs-sys v0.3.0\nlinux-raw-sys v0.12.0\nweb-sys v0.3.0\nstring v1.0.0\n" > "$tree_file"
expect_passed scan_shipped "$dist"
# The real graph, resolved by the real cargo.
expect_passed env AXON_BROWSER_DEPENDENCY_PACKAGE=axon-web-wasm bash "$guardrails" "$built"

# The graph must be complete, well formed, and rooted at the shipped package.
printf "other v1.0.0\n$clean_tree" > "$tree_file"
expect_rejected 'dependency graph root is other, not axon-web-wasm' scan_shipped "$dist"
printf '' > "$tree_file"
expect_rejected 'empty or truncated dependency graph' scan_shipped "$dist"
printf 'axon-web-wasm v0.1.0\nserde v1.0' > "$tree_file"
expect_rejected 'empty or truncated dependency graph' scan_shipped "$dist"
for record in '' 'serde v1.0.0?' 'serde v1.0.0-' 'serde v1.0.0+a+b' 'serde v1.0.0 trailing'; do
  printf 'axon-web-wasm v0.1.0\n%s\nserde v1.0.0\n' "$record" > "$tree_file"
  expect_rejected 'malformed dependency record' scan_shipped "$dist"
done
printf 'axon-web-wasm v0.1.0\nserde v1.0.0-rc.1+build-2 (*)\n' > "$tree_file"
expect_passed scan_shipped "$dist"
printf "$clean_tree" > "$tree_file"
# Output that looks complete does not excuse a failed command.
expect_rejected 'Command failed: cargo tree' env FAKE_CARGO_STATUS=2 PATH="$tmpdir/bin:$PATH" \
  FAKE_TREE="$tree_file" bash "$guardrails" --shipped "$dist"
for override in AXON_BROWSER_DEPENDENCY_PACKAGE=serde "AXON_BROWSER_WORKER_TREE_FILE=$tree_file" \
  "AXON_BROWSER_PACKAGE_FILES=$package_file"; do
  expect_rejected 'does not accept AXON_BROWSER_* overrides' env "$override" \
    bash "$guardrails" --shipped "$dist"
done

for planted in \
  '/registry/src/index/opendal-0.50.0/src/lib.rs' \
  '/registry/src/index/aws-sdk-s3-1.0.0/src/lib.rs' \
  '/git/checkouts/jsonwebtoken-0123456789abcdef/abc1234/src/lib.rs' \
  'event aws_config::load' \
  'event yup_oauth2::client' \
  'event google_cloud_storage::client'; do
  write_shipped "$planted"
  expect_rejected 'denylisted crate detected in artifact' scan_shipped "$dist" "$tarball"
done

for parts in 'AWS_SECRET ACCESS_KEY' 'GOOGLE_APPLICATION CREDENTIALS' 'private key'; do
  write_shipped "config ${parts/ /_}=fake"
  expect_rejected 'secret-like marker detected in artifact' scan_shipped "$dist" "$tarball"
done

# The result must not depend on shell tools whose failure could read as "no match" or "zero".
mkdir "$tmpdir/broken"
for tool in awk cmp cp find grep gzip head mktemp od sed shasum sort tar tr wc; do
  printf '#!/bin/sh\nexit 1\n' > "$tmpdir/broken/$tool"
  chmod +x "$tmpdir/broken/$tool"
done
scan_without_tools() {
  PATH="$tmpdir/broken:$PATH" TMPDIR="$tmpdir/absent" scan_shipped "$dist" "$tarball"
}
expect_rejected 'secret-like marker detected in artifact' scan_without_tools
write_shipped 'clean'
expect_passed scan_without_tools
grep -Fq 'graph has 2 packages' "$output"

# A difference between the copies must not hide behind a clean dist.
fixture wasm "$built" 'other'
expect_rejected ' differs from ' scan_shipped "$dist" "$tarball"
write_shipped 'clean'

# Missing, ambiguous and misplaced artifacts.
expect_rejected 'usage:' scan_shipped
expect_rejected 'no such file' scan_shipped "$tmpdir/absent"
expect_rejected 'no such file' scan_shipped "$dist" "$tmpdir/absent.tgz"
mkdir "$tmpdir/empty"
expect_rejected 'expected exactly one WASM file' scan_shipped "$tmpdir/empty"
cp "$built" "$dist/second.wasm"
expect_rejected 'expected exactly one WASM file' scan_shipped "$dist"
mv "$built" "$tmpdir/engine.wasm"
expect_rejected 'unexpected WASM location second.wasm' scan_shipped "$dist"
rm "$dist/second.wasm"
ln -s "$tmpdir/engine.wasm" "$built"
expect_rejected 'is not a regular file' scan_shipped "$dist"
rm "$built"
mv "$tmpdir/engine.wasm" "$built"

bad_tarball="$tmpdir/bad.tgz"
fixture tar "$bad_tarball" "package/package.json=$package_file"
expect_rejected 'expected exactly one WASM file' scan_shipped "$bad_tarball"
fixture tar "$bad_tarball" "$packed=$built" "$packed=$built"
expect_rejected 'expected exactly one WASM file' scan_shipped "$bad_tarball"
for member in '../x.wasm' "-$wasm_name" '--to-command=x.wasm' "package/$wasm_name" \
  "package/assets/../$wasm_name" "/$packed" "package/assets/other.wasm"; do
  # `=` separates the member from its file, so spell it differently inside a name.
  fixture tar "$bad_tarball" "${member/=/-}=$built"
  expect_rejected 'unexpected WASM location' scan_shipped "$bad_tarball"
done
fixture tar "$bad_tarball" "$packed=@/etc/hosts"
expect_rejected 'is not a regular file or directory' scan_shipped "$bad_tarball"
printf 'not a tarball' > "$bad_tarball"
expect_rejected 'incorrect header check' scan_shipped "$bad_tarball"
printf 'not a tarball' | gzip > "$bad_tarball"
expect_rejected 'is truncated' scan_shipped "$bad_tarball"

# The whole module must be valid, not only its header.
: > "$built"
expect_rejected 'is not a valid WebAssembly module' scan_shipped "$dist"
printf '\0asm\1\0\0\0\1\177' > "$built"
expect_rejected 'is not a valid WebAssembly module' scan_shipped "$dist"

echo "browser dependency guardrail regression coverage passed"
