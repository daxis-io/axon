#!/usr/bin/env bash
# Post-link one cdylib using the Axon app's bindgen flags, then run its Binaryen reference pass.
set -euo pipefail
if [[ $# != 2 ]]; then
    echo "usage: $0 RELEASE_CDYLIB NEW_OUTPUT_DIRECTORY" >&2
    exit 2
fi
cli=${WASM_BINDGEN:-wasm-bindgen}
test "$("$cli" --version)" = "wasm-bindgen 0.2.126"
test "$(wasm-opt --version)" = "wasm-opt version 129"
test "$(brotli --version)" = "brotli 1.2.0"
mkdir "$2"
cp "$1" "$2/input.wasm"
"$cli" --target web --typescript --remove-name-section --out-name proof --out-dir "$2/stripped" "$2/input.wasm"
measure() {
    local pkg=$1
    brotli -q 11 "$pkg/proof_bg.wasm"
    wc -c "$pkg/proof_bg.wasm" "$pkg/proof_bg.wasm.br"
    shasum -a 256 "$pkg/proof.js" "$pkg/proof_bg.wasm" "$pkg/proof_bg.wasm.br"
}
measure "$2/stripped"
mkdir "$2/oz"
cp "$2/stripped/proof.js" "$2/oz/proof.js"
BINARYEN_CORES=2 wasm-opt -Oz "$2/stripped/proof_bg.wasm" -o "$2/oz/proof_bg.wasm"
measure "$2/oz"
