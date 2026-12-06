#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../../.."
tmp_base="${TMPDIR:-/tmp}"
min_kib=$((12 * 1024 * 1024))

enough_space() {
    local available
    available="$(df -Pk "$1" | awk 'END {print $4}')"
    if (( available < min_kib )); then
        printf 'SKIP smoke-1g: %s has %s KiB free, needs at least %s KiB\n' "$1" "$available" "$min_kib"
        [[ ${SMOKE_ALLOW_SKIP:-0} == 1 ]] && exit 0
        exit 1
    fi
}

enough_space "$tmp_base"
enough_space "$PWD"
cargo_cmd=(cargo)
if [[ -z "${CARGO_TARGET_DIR:-}" ]] && command -v cargo-shared >/dev/null; then
    cargo_cmd+=(shared)
fi
"${cargo_cmd[@]}" test -p axon-dist-datagen --test generated --locked --no-run
enough_space "$tmp_base"

dir="$(mktemp -d "$tmp_base/axon-datagen.XXXXXXXX")"
trap 'find "$dir" -depth -delete' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
AXON_DATAGEN_SMOKE_DIR="$dir" "${cargo_cmd[@]}" test -p axon-dist-datagen --test generated --locked \
    run_smoke -- --ignored --exact --nocapture
