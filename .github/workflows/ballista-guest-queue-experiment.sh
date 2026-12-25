#!/usr/bin/env bash
set -euo pipefail

git rev-parse HEAD
sha256sum dist-exec/ballista/target/debug/axon-ballista-guest
awk -F': ' '/model name/ { print $2; exit }' /proc/cpuinfo
namespace=dist-exec/ballista/scan/tests/real-worker/guest-namespace.sh
results="$AXON_STAGE_C/queue-runs.tsv"
: > "$results"

run_trial() (
    local trial
    trial=$(mktemp -d "$AXON_STAGE_C/queue-trial.XXXXXXXX")
    trap 'sudo rm -rf -- "$trial"' EXIT
    ln -s "$AXON_STAGE_C/fixtures" "$trial/fixtures"
    printf '\ntrial=%s capacity=%s case=%s\n' "$1" "$2" "$3"
    AXON_STAGE_C="$trial" AXON_QUEUE_CAPACITY="$2" AXON_GUEST_CASE="$3" bash "$namespace" "$4" | tee "$trial/output.log" || return $?
    if [[ "$3" != queue_growth ]]; then
        awk -v trial="$1" -v capacity="$2" -v name="$3" '$1 == name && /peak_rss=/ {print trial, capacity, $0; found++} END {exit found != 1}' "$trial/output.log" >> "$results"
    fi
)

for trial in {1..3}; do
    for capacity in 8 1; do
        run_trial "$trial" "$capacity" joined_100kb_utf8_view_ordered publish-one
    done
done
cat "$results"
