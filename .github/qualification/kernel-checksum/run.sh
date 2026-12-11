#!/usr/bin/env bash
set -euo pipefail

# Independently reviewed head of daxis-io/delta-kernel-rs #13.
kernel_rev=830cf001f807d5a9fc6a687061efc0319e7ab899
core_rev=fb524abf2c71227186560ea022fff78cc297c618
reference=80e37070d5ddecd011a083714bfcadd90b9dbc46
reference_kernel=19267ad648d8b58f3afed256120d8c058a3ec8b3
worker=f3c45829c5226b747fdc35c9144d3eb69a40a275
size=2090d9980a70e237eb7ba2280d50dc891e2fa42d
fixture_origin=8d52f15dfd303e1dec500afc5fd4d3cc29d414e2
lock_hash=66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3
dat_hash=f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418
poc=poc/roeap-browser
ax=https://github.com/daxis-io/axon.git
here=$(cd "$(dirname "$0")" && pwd)
mode=${1:?usage: run.sh archive|hosted EXISTING_WORK_DIR}
work=$(cd "${2:?supply an existing empty work directory under the Axon checkout}" && pwd)
out=$work/evidence
src=$work/reference/$poc
mkdir "$out"

stage() {
    for rev in "$reference" "$worker" "$size"; do
        if [[ "$mode" == hosted ]] && ! git cat-file -e "$rev^{commit}"; then
            git fetch --depth 1 --no-tags "$ax" "$rev"
        fi
        test "$(git rev-parse --verify "$rev^{commit}")" = "$rev"
    done
    mkdir -p "$work"/{reference,baseline,worker/.proof}
    git archive "$reference" "$poc"/{.cargo,Cargo.toml,src,qualify.py,conformance,kernel-candidate} |
        tar -x -C "$work/reference"
    git archive "$worker" "$poc"/{worker.js,qualify.py,qualification} apps/axon-web/public/fixtures/s3-perf |
        tar -x -C "$work/worker"
    git archive "$size" "$poc"/{size/check.py,evidence/kernel-semantic-browser.tar.gz} |
        tar -x -C "$work/worker"
    git show "$size:$poc/qualify.py" > "$work/worker/$poc/wire.py"
    python3 -B "$here/fixtures.py" stage "$work/worker"
    cp "$here/fixtures.sha256" "$out/"
    local receipts=$src/kernel-candidate/receipts.tar.gz
    tar -xzf "$receipts" -C "$work/baseline" new-dat corpus recovery.jsonl consumer/Cargo.lock
    printf '%s  %s\n' "$lock_hash" "$work/baseline/consumer/Cargo.lock" | shasum -a 256 -c -
}

reference_package() {
    tar -xzf "$src/kernel-candidate/package.tar.gz" -C "$out"
    brotli -d "$out/pkg/proof_bg.wasm.br"
    tar -xOzf "$src/kernel-candidate/receipts.tar.gz" build-package.sha256 > "$out/build-package.sha256"
}

checkout() {
    local repo=$1 dest=$2 rev=$3
    [[ "$rev" =~ ^[0-9a-f]{40}$ ]]
    git init -q "$dest"
    git -C "$dest" fetch --depth 1 --no-tags "$repo" "$rev"
    git -C "$dest" checkout -q --detach FETCH_HEAD
    test "$(git -C "$dest" rev-parse HEAD)" = "$rev"
}

build() (
    [[ "$kernel_rev" =~ ^[0-9a-f]{40}$ && "$kernel_rev" != "$reference_kernel" ]]
    # Work and Cargo's fresh repo cache both live on the runner workspace volume.
    df -h "$work"
    test "$(df -Pk "$work" | awk 'END {print $4}')" -ge $((12 * 1024 * 1024))
    export CARGO_HOME="$work/cargo-home" CARGO_TARGET_DIR="$work/target" CARGO_PROFILE_RELEASE_OPT_LEVEL=z
    rustup toolchain install 1.91.1 --profile minimal --target wasm32-unknown-unknown
    rustc +1.91.1 -Vv
    cargo +1.91.1 -V
    local_archive='wasm-bindgen-0.2.126-x86_64-unknown-linux-musl'
    curl -fLsS --retry 3 "https://github.com/wasm-bindgen/wasm-bindgen/releases/download/0.2.126/$local_archive.tar.gz" \
        -o "$work/bindgen.tar.gz"
    printf '%s  %s\n' 064948d58e2d6c0a745216477a639ba696216d6309aaa902939d1b865b1d869d "$work/bindgen.tar.gz" |
        sha256sum -c -
    tar -xzf "$work/bindgen.tar.gz" -C "$work"
    bindgen=$work/$local_archive/wasm-bindgen
    test "$("$bindgen" --version)" = 'wasm-bindgen 0.2.126'

    checkout https://github.com/daxis-io/delta-rs.git "$work/core" "$core_rev"
    checkout https://github.com/daxis-io/delta-kernel-rs.git "$work/kernel" "$kernel_rev"
    mkdir "$work/consumer"
    cp -R "$src"/{.cargo,src} "$work/consumer/"
    cp "$work/baseline/consumer/Cargo.lock" "$work/consumer/Cargo.lock"
    cd "$work/consumer"
    awk '{print} $0 == "[lib]" {print "name = \"roeap_browser_candidate\""}' "$src/Cargo.toml" > Cargo.toml
    cat >> Cargo.toml <<'TOML'

[patch."https://github.com/roeap/delta-rs"]
deltalake-core = { path = "../core/crates/core" }

[patch."https://github.com/roeap/delta-kernel-rs"]
delta_kernel = { path = "../kernel/kernel" }
TOML
    cp Cargo.toml Cargo.lock "$out/"
    target=wasm32-unknown-unknown
    cargo +1.91.1 tree --locked --target "$target" --features facade -e features > "$out/features.txt"
    cargo +1.91.1 build --locked --release --features facade --lib --target "$target" -j 2 \
        --message-format=json-render-diagnostics > "$out/artifacts.jsonl"
    printf '%s  Cargo.lock\n' "$lock_hash" | shasum -a 256 -c -
    raw=$(python3 - "$work" "$out" <<'PY'
import json, sys
from pathlib import Path
work, out = map(Path, sys.argv[1:])
linked = {}
for line in (out / "artifacts.jsonl").read_text().splitlines():
    row = json.loads(line)
    if row["reason"] == "compiler-artifact":
        linked.setdefault(row["target"]["name"], []).append(row)
for name, manifest in {
    "delta_kernel": "kernel/kernel/Cargo.toml",
    "delta_kernel_derive": "kernel/derive-macros/Cargo.toml",
    "deltalake_core": "core/crates/core/Cargo.toml",
    "deltalake_derive": "core/crates/derive/Cargo.toml",
}.items():
    assert {Path(r["manifest_path"]) for r in linked[name]} == {work / manifest}, name
for name in ("deltalake", "deltalake_wasm"):
    assert all("a686c3be5720c036efb80dded5fdaa995ebaab0c" in r["package_id"] for r in linked[name]), name
(raw,) = [p for row in linked["roeap_browser_candidate"] for p in row["filenames"] if p.endswith(".wasm")]
print(raw)
PY
    )
    mkdir "$out/pkg"
    "$bindgen" --target web --typescript --remove-name-section --out-name proof --out-dir "$out/pkg" "$raw"
    brotli -q 11 "$out/pkg/proof_bg.wasm"
    shasum -a 256 "$raw" > "$out/raw-link.sha256"
    (cd "$out/pkg" && shasum -a 256 proof.js proof_bg.wasm proof_bg.wasm.br) > "$out/build-package.sha256"
)

if [[ "$mode" == archive ]]; then
    stage
    reference_package
    cp -R "$work/baseline/new-dat" "$out/dat"
    cp -R "$work/baseline/corpus" "$work/baseline/recovery.jsonl" "$out/"
    python3 -B "$here/verify.py" "$work" "$out" --reference --archived-corpus
    exit
fi

test "$mode" = hosted
exec > >(tee "$out/commands.log") 2>&1
set -x
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
printf 'axon=%s\nreference_axon=%s\nreference_kernel=%s\nkernel=%s\ncore=%s\nworker=%s\nwire=%s\nfixtures=%s\nrun=%s/%s\nimage=%s %s\n' \
    "$(git rev-parse HEAD)" "$reference" "$reference_kernel" "${kernel_rev:-not-built}" "$core_rev" \
    "$worker" "$size" "$fixture_origin" \
    "$GITHUB_RUN_ID" "$GITHUB_RUN_ATTEMPT" "${ImageOS:-unknown}" "${ImageVersion:-unknown}" > "$out/source.txt"
uname -a
df -h "$work"
nproc
free -h
stage
curl -fLsS --retry 3 https://github.com/delta-incubator/dat/releases/download/v0.0.8-preview/v0.0.8_dat_workloads.tar.gz \
    -o "$work/dat.tar.gz"
(cd "$work" && printf '%s  dat.tar.gz\n' "$dat_hash" | tee "$out/dat-archive.sha256" | shasum -a 256 -c -)
checkout https://github.com/google/brotli.git "$work/brotli" 028fb5a23661f123017c060daa546b55cf4bde29
cmake -S "$work/brotli" -B "$work/brotli-build" -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=OFF
cmake --build "$work/brotli-build" --target brotli -j 2
export PATH="$work/brotli-build:$PATH"
test "$(brotli --version)" = 'brotli 1.2.0'
brotli --version
verify_args=()
if [[ -n "$kernel_rev" ]]; then
    build
else
    reference_package
    verify_args=(--reference)
fi
df -h "$work"
python3 -m venv "$work/venv"
python=$work/venv/bin/python
"$python" -m pip install --disable-pip-version-check --no-cache-dir playwright==1.57.0 pyarrow==22.0.0
"$python" --version
"$python" -m pip freeze
node --version
"$python" -m playwright --version
"$python" -m playwright install --with-deps chromium firefox webkit

pkg=$out/pkg
wasm=$(awk '$2=="proof_bg.wasm"{print $1}' "$out/build-package.sha256")
glue=$(awk '$2=="proof.js"{print $1}' "$out/build-package.sha256")
gate() {
    local suite=$1
    shift
    "$python" -B "$src/kernel-candidate/gate.py" "$suite" --pkg "$pkg" --wasm "$wasm" --glue "$glue" \
        --worker-root "$work/worker" "$@"
}
dat=0 corpus=0 life=0 node=0 verify=0 native=0
gate dat --dat "$work/dat.tar.gz" --cache "$work/trino" --out "$out/dat" || dat=$?
gate corpus --mode registered --brotli "$pkg/proof_bg.wasm.br" --out "$out/corpus" || corpus=$?
gate recovery --hosted --out "$out/recovery.jsonl" || life=$?
node --experimental-vm-modules --test "$work/worker/$poc/qualification/lifecycle.test.mjs" || node=$?
"$python" -B "$here/verify.py" "$work" "$out" "${verify_args[@]}" || verify=$?
if [[ -n "$kernel_rev" ]]; then
    (
        cd "$work/kernel" &&
        shasum -a 256 Cargo.lock > "$out/native-lock.sha256" &&
        CARGO_HOME="$work/cargo-home" CARGO_TARGET_DIR="$work/target" \
            cargo +1.91.1 test --locked -p delta_kernel --features arrow-58 --lib log_segment::crc_tests -j 2 \
            2>&1 | tee "$out/native.log"
    ) || native=$?
    if [[ "$native" == 0 ]] && ! grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed; 0 ignored;' "$out/native.log"; then
        native=1
    fi
else
    native=skipped
fi
printf 'dat=%s (known Spark difference requires 1)\ncorpus=%s\nlifecycle-storage=%s\nnode=%s\ncomparison=%s\nnative=%s\n' \
    "$dat" "$corpus" "$life" "$node" "$verify" "$native" | tee "$out/gate-exits.txt"
test "$dat/$corpus/$life/$node/$verify" = 1/0/0/0/0
[[ "$native" == 0 || "$native" == skipped ]]
