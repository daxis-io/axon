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
git -C "$root" archive "$fixture_rev" apps/axon-web/tests/fixtures | tar -x -C "$proof"
cli=${WASM_BINDGEN:-wasm-bindgen}
test "$("$cli" --version)" = "wasm-bindgen 0.2.126"

suffix=
lib=roeap_browser_proof
if [[ $# == 1 && $1 == --fixed ]]; then
    suffix=-fixed
    lib=roeap_browser_fixed
    fork="$proof/daxis-delta-rs"
    rev=fb524abf2c71227186560ea022fff78cc297c618
    if [[ ! -e "$fork" ]]; then
        git init --quiet "$fork"
        git -C "$fork" fetch --no-tags --depth 1 https://github.com/daxis-io/delta-rs.git "$rev"
        git -C "$fork" checkout --quiet --detach FETCH_HEAD
    fi
    if [[ $(git -C "$fork" rev-parse HEAD) != "$rev" || -n $(git -C "$fork" status --porcelain) ]]; then
        echo "Expected a clean Daxis delta-rs checkout at $rev in $fork" >&2
        exit 1
    fi
    mkdir -p "$proof/trial"
    cp -pR Cargo.lock .cargo src "$proof/trial/"
    # Cargo gives a root cdylib an unhashed name. Keep both variants in the shared release target.
    awk -v lib="$lib" '{print} $0 == "[lib]" {printf "name = \"%s\"\n", lib}' Cargo.toml > "$proof/trial/Cargo.toml"
    cd "$proof/trial"
    cat >> Cargo.toml <<'PATCH'

[patch."https://github.com/roeap/delta-rs"]
deltalake-core = { path = "../daxis-delta-rs/crates/core" }
PATCH
    cargo "+$toolchain" tree --features facade --target "$target" > /dev/null
    echo '135e19c13c6204a06aa165f739a2945bf5056625d18b546d9b8cb0492ad14a7e  Cargo.lock' | shasum -a 256 -c -
elif [[ $# != 0 ]]; then
    echo "Usage: $0 [--fixed]" >&2
    exit 2
fi

# Use the repository's shared target for routine checks when its helper is installed.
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
    --message-format json-render-diagnostics > "$proof/artifacts$suffix.jsonl"
stock=$(python3 - "$proof/artifacts$suffix.jsonl" <<'PYTHON'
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
"$cli" --target web --out-dir "$proof/pkg-stock$suffix" --out-name proof "$stock"
mkdir -p "$proof/pkg$suffix"
"$cli" --target web --out-dir "$proof/pkg$suffix" --out-name proof "$release_dir/$target/release/$lib.wasm"
shasum -a 256 Cargo.lock "$stock" "$proof/pkg-stock$suffix/proof_bg.wasm" "$release_dir/$target/release/$lib.wasm" "$proof/pkg$suffix/proof_bg.wasm" "$proof/pkg$suffix/proof.js"
