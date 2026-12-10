#!/usr/bin/env bash
# Run from the Axon checkout. The two archived workers have different protocols.
set -euo pipefail
work=$(cd "${1:?usage: stage.sh EXISTING_PRIVATE_DIRECTORY}" && pwd)
worker=f3c45829c5226b747fdc35c9144d3eb69a40a275
size=b82eb202270280558f122d06aa2b3a5f7b31cb21
fixtures=8d52f15dfd303e1dec500afc5fd4d3cc29d414e2
for rev in "$worker" "$size" "$fixtures"; do
    if ! git cat-file -e "$rev^{commit}"; then git fetch --no-tags origin "$rev"; fi
done
mkdir "$work/worker"
mkdir "$work/worker/.proof"
git archive "$worker" poc/roeap-browser/{worker.js,qualify.py,qualification/{runtime.py,driver.js,observe.js,shipping.py,lifecycle.test.mjs,lifecycle-receipts.tar.gz}} apps/axon-web/public/fixtures/s3-perf | tar -x -C "$work/worker"
git archive "$fixtures" apps/axon-web/tests/fixtures | tar -x -C "$work/worker/.proof"
git show "$size:poc/roeap-browser/qualify.py" > "$work/worker/poc/roeap-browser/wire.py"
git archive "$size" poc/roeap-browser/{size/check.py,evidence/kernel-semantic-browser.tar.gz} | tar -x -C "$work/worker"
mkdir "$work/old"
git show "$size:poc/roeap-browser/size/candidate.tar.gz" | tar -xz -C "$work/old"
brotli -d "$work/old/pkg/proof_bg.wasm.br"
