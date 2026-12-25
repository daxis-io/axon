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

for trial in {1..5}; do
    for capacity in 8 1; do
        run_trial "$trial" "$capacity" joined_100kb_utf8_view_ordered publish-one
    done
done
for capacity in 8 1; do
    run_trial 1 "$capacity" gib_upload_rss publish-memory
    run_trial 1 "$capacity" joined_sort_parts publish-one
done

cat "$results"
chosen=$(python3 - "$results" <<'PY'
import re
import sys
from collections import defaultdict
from statistics import median

peaks = defaultdict(list)
for line in open(sys.argv[1]):
    if "joined_100kb_utf8_view_ordered " in line:
        capacity = int(line.split()[1])
        peaks[capacity].append(int(re.search(r"peak_rss=(\d+)", line)[1]) / (1 << 20))
assert len(peaks[1]) == len(peaks[8]) == 5
for capacity, values in peaks.items():
    print(f"capacity={capacity} min/median/max MiB={min(values):.2f}/{median(values):.2f}/{max(values):.2f} spread={max(values)-min(values):.2f}", file=sys.stderr)
# The review's expected maximum is 1,218 MiB. Require at least 60 MiB of headroom.
print(1 if max(peaks[1]) <= 1220 and max(peaks[1])-min(peaks[1]) < max(peaks[8])-min(peaks[8]) else 8)
PY
)
echo "growth_capacity=$chosen"

cgroup="/sys/fs/cgroup/axon-queue-growth-$$"
if sudo mkdir "$cgroup"; then
    trap 'sudo rmdir "$cgroup"' EXIT
    if printf '4294967296\n' | sudo tee "$cgroup/memory.max" && printf '0\n' | sudo tee "$cgroup/memory.swap.max"; then
        export AXON_QUEUE_CGROUP="$cgroup"
    fi
fi
echo "growth_cgroup=${AXON_QUEUE_CGROUP:-unavailable}"
set +e
run_trial 1 "$chosen" queue_growth publish-one
status=$?
set -e
if [[ -n "${AXON_QUEUE_CGROUP:-}" ]]; then
    echo "growth cgroup bytes and events"
    sudo cat "$cgroup/memory.peak" "$cgroup/memory.events"
fi
exit "$status"
