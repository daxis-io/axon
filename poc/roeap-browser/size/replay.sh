#!/usr/bin/env bash
# Run from the Axon worktree root. Every invocation retains its complete outputs.
set -euo pipefail
variant=${1:-}
out=${2:-}
if ! { [[ "$variant" == z && $# == 2 ]] || [[ "$variant" == baseline && $# == 3 ]]; }; then
    echo "usage: $0 z NEW_OUT | baseline NEW_OUT ORIGINAL_PKG" >&2
    exit 2
fi
p=poc/roeap-browser
s=$p/size
revision=f3c45829c5226b747fdc35c9144d3eb69a40a275
# Both suites and the fault injector must use the qualified lifecycle JS.
git diff --quiet "$revision" -- "$p/worker.js" "$p/qualification/"{driver,observe}.js
test "$(brotli --version)" = "brotli 1.2.0"
mkdir -p .proof
mkdir "$out"
if [[ ! -d .proof/apps/axon-web/tests/fixtures ]]; then
    git archive 8d52f15dfd303e1dec500afc5fd4d3cc29d414e2 apps/axon-web/tests/fixtures | tar -x -C .proof
fi
if [[ "$variant" == z ]]; then
    tar -xf "$s/candidate.tar.gz" -C "$out"
    brotli -d "$out/pkg/proof_bg.wasm.br"
    brotli -q 11 -c "$out/pkg/proof_bg.wasm" | cmp - "$out/pkg/proof_bg.wasm.br"
else
    mkdir "$out/pkg"
    cp "$3/proof.js" "$3/proof_bg.wasm" "$out/pkg/"
    brotli -q 11 "$out/pkg/proof_bg.wasm"
fi
jq -er --arg v "$variant" '.[$v] | "\(.sha256)  proof_bg.wasm\n\(.br_sha256)  proof_bg.wasm.br\n\(.glue_sha256)  proof.js"' \
    "$s/sizes.json" | (cd "$out/pkg" && shasum -a 256 -c -)
pin=$(jq -er --arg v "$variant" '.[$v].sha256' "$s/sizes.json")
worker=$(git show "$revision:$p/worker.js" | shasum -a 256 | cut -d' ' -f1)
uv run --python 3.11 "$p/qualify.py" --mode registered --pkg "$out/pkg" \
    --brotli "$out/pkg/proof_bg.wasm.br" --out "$out/$variant-wire"
uv run --python 3.11 "$p/qualification/runtime.py" --pkg "$out/pkg" --hosted \
    --expected-wasm-sha256 "$pin" --expected-worker-sha256 "$worker" --out "$out/$variant-worker.jsonl"
python3 "$s/check.py" "$variant" "$out/$variant-wire" --worker "$out/$variant-worker.jsonl" \
    --worker-reference f3c45829 --pkg "$out/pkg"
