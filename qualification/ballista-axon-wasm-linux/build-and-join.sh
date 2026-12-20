#!/bin/bash
set -euo pipefail
umask 077
q=$(cd -- "$(dirname -- "$0")" && pwd)
work=$1 report=$2
cd "$work"
exec > >(tee -a "$report/progress.log") 2>&1
export TZ=UTC TMPDIR="$work/tmp"
mkdir "$TMPDIR" assets toolchain toolchain-input
phase() { printf '%s\n' "$1" > "$report/phase.txt"; date -u; }
phase preflight
test "$(bash "$q/check-review-head.sh" "$EXPECT_HEAD" "$REVIEW_LABEL")" = "$(cat "$report/review-head.txt")"
test "$(uname -sm)" = "Linux x86_64"
df -Pk "$work" > "$report/disk-before.txt"
test "$(awk 'END {print $4}' "$report/disk-before.txt")" -ge 25165824
tar -xzf "$q/inputs.tar.gz" -C assets
(cd assets && sha256sum -c "$q/INPUTS.sha256")
printf '%s  %s\n' b146131df701be11195c92390a895666dd4fea592618ef3049844dc292eaeb3b "$q/axon_ballista_spike.rs" | sha256sum -c -
test "$(git hash-object "$q/axon_ballista_spike.rs")" = 98fe94adcab26f8d2866d0d9108b2d44e6ca1fbf
install -m 0755 "$q/cargo-shared" "$work/cargo-shared"
test -x "$work/cargo-shared"
node_bin=$(command -v node)
python_bin=$(command -v python3)
test "$(node -v)" = v25.4.0
uname -a > "$report/platform.txt"
cat /etc/os-release >> "$report/platform.txt"
node -v > "$report/node.txt"
cp "$q/"{leaf-artifact.json,toolchain-pin.json,INPUTS.sha256} "$report/"
phase locked-public-inputs
(cd assets/tools && npm ci --ignore-scripts --no-audit --no-fund --cache "$work/npm-cache")
"$python_bin" - "$q/toolchain-pin.json" <<'PY' > toolchain-input/download.txt
import json,sys
with open(sys.argv[1]) as f: pin=json.load(f)
assert pin["target"]=="x86_64-unknown-linux-gnu"
for component in pin["minimal_components"].values():
    print(component["xz_hash"],component["xz_url"])
PY
while read -r digest url; do
    archive="toolchain-input/${url##*/}"
    curl -q -fSsL --retry 2 --max-time 240 --proto '=https' -o "$archive" "$url"
    printf '%s  %s\n' "$digest" "$archive" | sha256sum -c -
    tar -C toolchain-input -xf "$archive"
    bash "${archive%.tar.xz}/install.sh" --prefix="$work/toolchain" --disable-ldconfig
done < toolchain-input/download.txt
unset RUSTUP_TOOLCHAIN RUSTFLAGS CARGO_ENCODED_RUSTFLAGS
export PATH="$work/toolchain/bin:$work:$PATH" CARGO_HOME="$work/cargo" CARGO_TARGET_DIR="$work/target-linux"
export CARGO_PROFILE_DEV_DEBUG=line-tables-only CARGO_INCREMENTAL=0
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
rustc -Vv > "$report/rustc.txt"
cargo -Vv > "$report/cargo.txt"
grep -qx 'host: x86_64-unknown-linux-gnu' "$report/rustc.txt"
grep -qx 'release: 1.95.0' "$report/rustc.txt"
git init --quiet src
git -C src fetch --depth 1 https://github.com/apache/datafusion-ballista.git 40a6197aa10cc899f540b6160a6a8b46aff745a7
git -C src switch --detach FETCH_HEAD
test "$(git -C src rev-parse HEAD)" = 40a6197aa10cc899f540b6160a6a8b46aff745a7
test "$(git -C src rev-parse 'HEAD^{tree}')" = d828c42c44e15e6658eaeceb1074600b71d16f3e
git -C src rev-parse HEAD 'HEAD^{tree}' > "$report/git-pins.txt"
cd src
printf '%s  %s\n' 888a3e3b009d8da76717b9a2a4802d1829db1132772c96420b9ec79c1fd8a38a Cargo.lock | sha256sum -c -
sha256sum Cargo.lock > "$report/built-lock.sha256"
cargo --list > "$report/cargo-commands.txt"
test "$(command -v cargo-shared)" = "$work/cargo-shared"
grep -Eq '^[[:space:]]*shared([[:space:]]|$)' "$report/cargo-commands.txt"
cargo shared fetch --locked --target x86_64-unknown-linux-gnu
phase locked-stock-link-inputs
cargo shared build --offline --locked -j 4 -p ballista-scheduler -p ballista-executor -p ballista-cli \
    --bin ballista-scheduler --bin ballista-executor --bin ballista-cli --message-format=json-render-diagnostics \
    > "$work/cargo-artifacts.jsonl" 2> "$report/build.log"
test -z "$(git status --porcelain)"
phase reviewed-adapter-link
"$python_bin" "$q/link-adapter.py" "$work" "$q/axon_ballista_spike.rs" "$report"
cd "$work"
"$python_bin" "$q/proof_identity.py" create "$work/build-identity.json" "$work/axon-ballista-spike" "$EXPECT_HEAD" "$REVIEW_LABEL"
cp "$work/build-identity.json" "$report/"
sha256sum axon-ballista-spike > "$report/executable.sha256"
file axon-ballista-spike > "$report/executable.file"
grep -Fq 'ELF 64-bit' "$report/executable.file"
grep -Fq 'x86-64' "$report/executable.file"
ldd axon-ballista-spike > "$report/executable.ldd"
mkdir "$work/export"
tar -cf - axon-ballista-spike build-identity.json | xz -1 -c > "$work/adapter.tmp.tar.xz"
test "$(wc -c < "$work/adapter.tmp.tar.xz")" -le 134217728
mv "$work/adapter.tmp.tar.xz" "$work/export/axon-ballista-spike.tar.xz"
(cd "$work/export" && sha256sum axon-ballista-spike.tar.xz > ARCHIVE.sha256)
phase loopback-only
node_dir=$(dirname "$node_bin")
# The root shell executes literal namespace setup only. User scripts run after setpriv.
run_rc=0
# shellcheck disable=SC2016
sudo -n env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin HOME=/root LC_ALL=C \
  unshare --net /bin/bash -euo pipefail -c '
    ip link set lo up
    test "$(ip -o link show | wc -l)" -eq 1
    ip -brief address
    owner=$1 group=$2 path=$3 local_home=$4 scratch=$5
    shift 5
    rc=0
    setpriv --reuid "$owner" --regid "$group" --clear-groups --inh-caps=-all --bounding-set=-all --no-new-privs \
      env -i PATH="$path:/usr/sbin:/usr/bin:/sbin:/bin" HOME="$local_home" TMPDIR="$scratch" LC_ALL=C LANG=C "$@" || rc=$?
    listeners=$(ss -H -lntp)
    if [[ -n $listeners ]]; then printf "%s\n" "$listeners"; exit 1; fi
    printf "%s\n" no_remaining_tcp_listeners
    exit "$rc"
  ' _ "$EUID" "$(id -g)" "$node_dir" "$HOME" "$TMPDIR" "$python_bin" "$q/run-joined.py" "$work" "$work/run" "$EXPECT_HEAD" "$REVIEW_LABEL" || run_rc=$?
if [[ -f "$work/run/joined-receipt.json" || $run_rc == 0 ]]; then
    "$python_bin" "$q/proof_identity.py" receipt "$work/run/joined-receipt.json" "$work/axon-ballista-spike" "$EXPECT_HEAD" "$REVIEW_LABEL"
fi
if [[ $run_rc != 0 ]]; then exit "$run_rc"; fi
phase "done"
