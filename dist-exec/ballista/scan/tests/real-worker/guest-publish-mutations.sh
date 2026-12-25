#!/usr/bin/env bash
set -euo pipefail
rig=dist-exec/ballista/scan/tests/real-worker
guest=dist-exec/ballista/scan/src/guest
host=dist-exec/ballista/scan/src/host.rs
cp "$host" "$AXON_STAGE_C/publish-host-original.rs"
cp "$guest/result.rs" "$AXON_STAGE_C/publish-result-original.rs"
cp "$guest.rs" "$AXON_STAGE_C/publish-guest-original.rs"
restore() {
    cp "$AXON_STAGE_C/publish-host-original.rs" "$host"
    cp "$AXON_STAGE_C/publish-result-original.rs" "$guest/result.rs"
    cp "$AXON_STAGE_C/publish-guest-original.rs" "$guest.rs"
}
trap restore EXIT
while read -r mutation test proof; do
    restore
    python3 "$rig/guest-publish-mutations.py" "$mutation"
    log="$AXON_STAGE_C/publish-mutation-$mutation.log"
    if [[ "$mutation" == omit-marker || "$mutation" == omit-type-check ]]; then
        if cargo +1.95.0 test --locked --manifest-path dist-exec/ballista/Cargo.toml -p axon-ballista-scan --lib "$test" -- --exact > "$log" 2>&1; then
            cat "$log"
            exit 1
        fi
    else
        cargo +1.95.0 build --locked --manifest-path dist-exec/ballista/Cargo.toml -p axon-ballista-scan --bin axon-ballista-guest
        if AXON_GUEST_CASE="$test" bash "$rig/guest-namespace.sh" publish-one > "$log" 2>&1; then
            cat "$log"
            exit 1
        fi
    fi
    cat "$log"
    grep -Fq "$test" "$log"
    grep -Fq "$proof" "$log"
    if [[ "$mutation" == omit-guest-second-pass ]]; then
        grep -Fq 'guest stderr must match the expected code (scans=0, uploads=0, publishes=0)' "$log"
    fi
    printf 'mutation caught: %s by %s\n' "$mutation" "$test"
done <<'CASES'
early-publish finish_fails_after_parts published
reencode upload_stored_reply_lost encoded bytes
skip-debit lower_upload_limit guest_gate_conflict
use-first-share upload_retries_exhausted retry must use its reserved upload share
fail-after-publish all_publish_replies_lost fail must stay unsent after publication or a fenced attempt
omit-marker guest::result::tests::eight_mib_includes_the_end_marker the end marker must count toward the part limit
omit-type-check guest::result::tests::refuses_batch_with_mismatched_types_before_encoding batch types must match the declared result schema
omit-compaction joined_sort_nested_view_parts guest_row_too_large
omit-guest-second-pass joined_distinct_md5 guest_result_schema_mismatch
large-batches joined_100kb_utf8_view_ordered wide shuffle input batch rows 8192 exceeds 1024
CASES
