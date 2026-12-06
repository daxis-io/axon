#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
root=$(git rev-parse --show-toplevel)
proof="$root/.proof"
mkdir -p "$proof"
target=wasm32-unknown-unknown
toolchain=1.91.1
fixture_rev=8d52f15dfd303e1dec500afc5fd4d3cc29d414e2
if ! git cat-file -e "$fixture_rev^{commit}" 2>/dev/null; then
    git fetch --no-tags origin "$fixture_rev"
fi
git archive "$fixture_rev" apps/axon-web/tests/fixtures | tar -x -C "$proof"
cli=${WASM_BINDGEN:-wasm-bindgen}
test "$("$cli" --version)" = "wasm-bindgen 0.2.126"

# The consumer is its own workspace. On machines without Axon's cargo-shared
# helper, run the same checks with an explicit target directory.
check=(cargo "+$toolchain" check)
if command -v cargo-shared >/dev/null; then
    check=(cargo "+$toolchain" shared check)
fi
"${check[@]}" --locked --no-default-features --lib --target "$target" -j 5
"${check[@]}" --locked --features datafusion --lib --target "$target" -j 5
export CARGO_TARGET_DIR="${ROEAP_RELEASE_TARGET:-${CARGO_TARGET_DIR:-$proof/target}}"
release_dir=$(cargo "+$toolchain" metadata --locked --no-deps --format-version 1 |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
cargo "+$toolchain" build --locked --release --features facade --lib --target "$target" -j 6 \
    --message-format json-render-diagnostics > "$proof/artifacts.jsonl"
stock=$(python3 - "$proof/artifacts.jsonl" <<'PYTHON'
import json, sys
with open(sys.argv[1]) as f:
    paths = [p for item in map(json.loads, f) if item.get("reason") == "compiler-artifact"
             and item["target"]["name"] == "deltalake_wasm"
             for p in item["filenames"] if p.endswith(".wasm")]
if len(paths) != 1:
    raise SystemExit(f"expected one linked deltalake_wasm cdylib, got {paths}")
print(paths[0])
PYTHON
)
"$cli" --target web --out-dir "$proof/pkg-stock" --out-name proof "$stock"
mkdir -p "$proof/pkg"
"$cli" --target web --out-dir "$proof/pkg" --out-name proof "$release_dir/$target/release/roeap_browser_proof.wasm"
shasum -a 256 Cargo.lock "$stock" "$proof/pkg-stock/proof_bg.wasm" "$release_dir/$target/release/roeap_browser_proof.wasm" "$proof/pkg/proof_bg.wasm" "$proof/pkg/proof.js"
