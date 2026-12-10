#!/usr/bin/env bash
# Stops everything bench-local.sh started under WORK_DIR and verifies that nothing is left:
# every recorded process has exited, no recorded port is listening, and the native executor's
# dedicated scratch directory is empty. Then it removes WORK_DIR, the run's own directory that
# bench-local.sh created (it must carry its marker; a parent BENCH_WORK_DIR never does, so it is
# never removed). Exits non-zero if anything is left behind.
#
# Usage: crates/dist-bench/scripts/teardown-local.sh WORK_DIR   (BENCH_KEEP_WORK=1 keeps it)
set -uo pipefail
work=${1:?usage: teardown-local.sh WORK_DIR}
[[ -d "$work" ]] || { echo "teardown: $work does not exist"; exit 0; }
[[ -f "$work/.axon-bench-work" ]] || { echo "teardown: $work is not a bench work directory (no marker)" >&2; exit 1; }
left=0
pids=$(cat "$work/pids" 2>/dev/null || true)
for pid in $pids; do
    kill "$pid" 2>/dev/null || true
done
for _ in $(seq 1 50); do
    alive=0
    for pid in $pids; do
        if kill -0 "$pid" 2>/dev/null; then alive=1; fi
    done
    [[ $alive == 0 ]] && break
    sleep 0.2
done
for pid in $pids; do
    if kill -0 "$pid" 2>/dev/null; then
        echo "teardown: process $pid still alive after SIGTERM; sending SIGKILL" >&2
        kill -9 "$pid" 2>/dev/null || true
        sleep 0.5
        if kill -0 "$pid" 2>/dev/null; then echo "teardown: process $pid survived" >&2; left=1; fi
    fi
done
for port in $(cat "$work/ports" 2>/dev/null || true); do
    for _ in $(seq 1 25); do
        lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1 || break
        sleep 0.2
    done
    if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
        echo "teardown: port $port is still listening:" >&2
        lsof -nP -iTCP:"$port" -sTCP:LISTEN >&2
        left=1
    fi
done
if [[ -d "$work/scratch-native" ]]; then
    entries=$(find "$work/scratch-native" -mindepth 1 | head -5)
    if [[ -n "$entries" ]]; then
        echo "teardown: the native executor's scratch is not empty:" >&2
        echo "$entries" >&2
        left=1
    fi
fi
echo "teardown: processes=$(echo $pids | wc -w | tr -d ' ') stopped, ports=$(wc -l <"$work/ports" 2>/dev/null | tr -d ' ') free, scratch empty: $([[ $left == 0 ]] && echo yes || echo NO)"
if [[ $left == 0 && "${BENCH_KEEP_WORK:-0}" != 1 ]]; then
    rm -rf "$work"
    echo "teardown: removed $work"
fi
exit "$left"
