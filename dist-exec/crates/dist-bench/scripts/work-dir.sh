# Sourced by bench-local.sh. bench_work_dir creates this run's OWN new directory inside
# BENCH_WORK_DIR (default: the temporary directory), never reusing or deleting anything that was
# there before, and puts the report (BENCH_OUT, default <parent>/<run>-out) outside it, so the
# teardown (which deletes only the marked run directory) never removes a scorecard.
# Sets BENCH_RUN_DIR and BENCH_RUN_OUT.
bench_work_dir() {
    local parent=${BENCH_WORK_DIR:-${TMPDIR:-/tmp}}
    parent=${parent%/}
    mkdir -p "$parent"
    BENCH_RUN_DIR=$(mktemp -d "$parent/axon-bench.XXXXXX")
    touch "$BENCH_RUN_DIR/.axon-bench-work"
    BENCH_RUN_OUT=${BENCH_OUT:-$BENCH_RUN_DIR-out}
    BENCH_RUN_OUT=${BENCH_RUN_OUT%/}
    case "$BENCH_RUN_OUT/" in
        "$BENCH_RUN_DIR"/*)
            echo "error: BENCH_OUT ($BENCH_RUN_OUT) must be outside the run directory $BENCH_RUN_DIR (the teardown deletes it)" >&2
            rmdir "$BENCH_RUN_DIR" 2>/dev/null || rm -f "$BENCH_RUN_DIR/.axon-bench-work"
            return 1
            ;;
    esac
    mkdir -p "$BENCH_RUN_OUT"
}

# bench_keep_evidence SCORECARD: succeeds (keep the run's state) unless the scorecard proves a
# clean run: present and readable, every run identical, nothing retained for reconciliation.
# bench-local.sh then keeps the run directory (local R2 state, logs) for the teardown, which
# stops the processes but removes nothing.
bench_keep_evidence() {
    python3 - "$1" <<'PY'
import json, sys
try:
    card = json.load(open(sys.argv[1]))
except Exception:
    sys.exit(0)
verdict = card.get("verdict") or {}
clean = (
    verdict.get("all_identical") is True
    and verdict.get("failures", 1) == 0
    and not card.get("retained_for_reconciliation")
    and not card.get("stopped")
)
sys.exit(1 if clean else 0)
PY
}

# Record failures even if the matrix never produced a scorecard. Keep a malformed card intact.
bench_record_failure() {
    printf '%s\n' "$1" >"$2/evidence-dir.txt"
    python3 - "$1" "$2/scorecard.json" <<'PY'
import json, os, pathlib, sys, tempfile
work, path = sys.argv[1], pathlib.Path(sys.argv[2])
try:
    card = json.loads(path.read_text())
except FileNotFoundError:
    card = {}
except ValueError:
    path = path.with_name("scorecard.failure.json")
    card = {}
card.update(evidence_dir=work, qualification_passed=False)
with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as f:
    json.dump(card, f, indent=2)
os.replace(f.name, path)
PY
}
