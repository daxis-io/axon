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
