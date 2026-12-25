#!/usr/bin/env bash
set -euo pipefail
mode=$1
tmp=$(mktemp -d "$(realpath "$AXON_STAGE_C")/guest.XXXXXXXX")
mkdir "$tmp/scratch"
printf '127.0.0.1 localhost gate.internal\n' > "$tmp/hosts"
export AXON_GUEST_BINARY="$(realpath dist-exec/ballista/target/debug/axon-ballista-guest)"
sudo --preserve-env=AXON_STAGE_C,AXON_STAGE_C_BINARY,AXON_GUEST_BINARY,AXON_GUEST_CASE,CLOUDFLARE_CF_FETCH_ENABLED unshare --mount --net --fork     bash -euc '
        mount --make-rprivate /
        mount --bind "$1/hosts" /etc/hosts
        mkdir -p /scratch
        mount --bind "$1/scratch" /scratch
        ip link set lo up
        exec "$2" "$3" "$4"
    ' guest-proof "$tmp" "$(command -v node)" "$(realpath dist-exec/ballista/scan/tests/real-worker/run.mjs)" "$mode"
