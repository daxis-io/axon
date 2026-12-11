#!/usr/bin/env bash
# Build in a private directory; target may be an isolated clone of #172's z-target.
set -euo pipefail
src=$(cd "$(dirname "$0")/.." && pwd)
work=$(cd "${1:?usage: build.sh EXISTING_PRIVATE_DIRECTORY}" && pwd)
cli=${WASM_BINDGEN:-wasm-bindgen}
test "$("$cli" --version)" = "wasm-bindgen 0.2.126"
checkout() {
    local repo=$1 dir=$2 rev=$3
    if [[ ! -e "$dir" ]]; then
        git init -q "$dir"
        git -C "$dir" fetch --depth 2 --no-tags "https://github.com/daxis-io/$repo.git" "$rev"
        git -C "$dir" checkout -q --detach FETCH_HEAD
    fi
    test "$(git -C "$dir" rev-parse HEAD)" = "$rev"
    test -z "$(git -C "$dir" status --porcelain)"
}
cd "$work"
checkout delta-rs core fb524abf2c71227186560ea022fff78cc297c618
checkout delta-kernel-rs kernel 19267ad648d8b58f3afed256120d8c058a3ec8b3
test "$(git -C kernel rev-parse HEAD^)" = 0fc30a8f6c15550e03599bff249ad63e341a8858
mkdir consumer
cp -R "$src"/{.cargo,Cargo.lock,src} consumer/
awk '{print} $0 == "[lib]" {print "name = \"roeap_browser_candidate\""}' "$src/Cargo.toml" > consumer/Cargo.toml
cat >> consumer/Cargo.toml <<'TOML'

[patch."https://github.com/roeap/delta-rs"]
deltalake-core = { path = "../core/crates/core" }

[patch."https://github.com/roeap/delta-kernel-rs"]
delta_kernel = { path = "../kernel/kernel" }
TOML
cd consumer
export CARGO_TARGET_DIR="$work/target" CARGO_PROFILE_RELEASE_OPT_LEVEL=z
target=wasm32-unknown-unknown
cargo +1.91.1 tree --target "$target" --features facade -e features > "$work/features.txt"
# Path packages omit source IDs. Verify both the old semantic lock and the resolved paths.
echo '66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3  Cargo.lock' | shasum -a 256 -c -
cargo +1.91.1 build --locked --release --features facade --lib --target "$target" -j 1 \
    --message-format=json-render-diagnostics > "$work/artifacts.jsonl"
raw=$(python3 - "$work" <<'PY'
import json, sys
from pathlib import Path
work = Path(sys.argv[1])
linked = {r["target"]["name"]: r for r in map(json.loads, (work / "artifacts.jsonl").read_text().splitlines())
          if r["reason"] == "compiler-artifact"}
for name, directory in [("delta_kernel", "kernel"), ("delta_kernel_derive", "kernel"),
                        ("deltalake_core", "core")]:
    assert Path(linked[name]["manifest_path"]).is_relative_to(work / directory), linked[name]
for name in ("deltalake", "deltalake_wasm"):
    assert "a686c3be5720c036efb80dded5fdaa995ebaab0c" in linked[name]["package_id"]
(raw,) = [p for p in linked["roeap_browser_candidate"]["filenames"] if p.endswith(".wasm")]
print(raw)
PY
)
mkdir "$work/pkg"
"$cli" --target web --typescript --remove-name-section --out-name proof --out-dir "$work/pkg" "$raw"
test "$(brotli --version)" = 'brotli 1.2.0'
brotli -q 11 "$work/pkg/proof_bg.wasm"
shasum -a 256 "$raw" "$work/pkg/"{proof.js,proof_bg.wasm,proof_bg.wasm.br}
wc -c "$work/pkg/"{proof.js,proof_bg.wasm,proof_bg.wasm.br}
(cd "$work/pkg" && shasum -a 256 proof_bg.wasm proof.js proof_bg.wasm.br) > "$work/build-package.sha256"
