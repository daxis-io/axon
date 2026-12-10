#!/bin/sh
# Builds axon-scan-leaf for wasm32-unknown-unknown (the feature set the Worker shim uses: no
# `native`) and proves no std::time panic path is reachable from `execute` (contract v1 and v2)
# or from `execute_scan_to_objects` (contract v3 Parquet export).
#
# The `wasm_probe` example is a cdylib exporting one function that runs `execute`; the
# linker keeps exactly what that call graph can reach. std's wasm32-unknown-unknown
# `Instant::now`/`SystemTime::now` panic with "time not implemented on this platform", so that
# string appearing in the probe means a reachable wall-clock call.
#
# zstd-sys compiles C for wasm32: CC/AR must target wasm (on macOS, Homebrew LLVM):
#   CC_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/clang \
#   AR_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/llvm-ar  crates/scan-leaf/scripts/check-wasm.sh
# Ubuntu's clang already supports the wasm32 target.
set -eu
cd "$(dirname "$0")/../../.."
target_dir=${CARGO_TARGET_DIR:-target}

cargo check -p axon-scan-leaf --target wasm32-unknown-unknown --locked
cargo build -p axon-scan-leaf --target wasm32-unknown-unknown --release --locked
cargo build -p axon-scan-leaf --example wasm_probe --target wasm32-unknown-unknown --release --locked

probe="$target_dir/wasm32-unknown-unknown/release/examples/wasm_probe.wasm"
if ! LC_ALL=C grep -a -q axon_scan_leaf_probe "$probe"; then
    echo "error: $probe does not export the probe; the check would be vacuous" >&2
    exit 1
fi
if LC_ALL=C grep -a -q "time not implemented on this platform" "$probe"; then
    echo "error: a std::time call is reachable from execute on wasm32" >&2
    exit 1
fi
echo "ok: no std::time panic path in $probe ($(wc -c < "$probe" | tr -d ' ') bytes)"
