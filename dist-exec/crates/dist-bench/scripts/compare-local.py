"""Fail closed unless every matched native/loopback phase has identical typed SQL rows."""
import collections
import json
import sys
from pathlib import Path

card, native = [json.loads(Path(p).read_bytes()) for p in sys.argv[1:]]
workloads = set("W1 W2 W3 W4 J B S O K R".split())
levels, warm_reps = card["settings"]["concurrency"], card["settings"]["reps"]
expected = {
    (workload, c, rep): c
    for workload in workloads for c in levels for rep in range(warm_reps + 1)
}
pins = {name: version for name, _, version in native["pins"]}
if not (
    card["target"] == "local" and card["verdict"]["all_identical"]
    and native["status"] == "completed" and card["fixture_sha256"] == native["fixture_sha256"]
    and card["source"] == native["source"] and levels == native["concurrency"]
    and warm_reps == native["warm_reps"] and card["settings"]["catalog"] == native["catalog"]
    and card["settings"]["deadline_ms"] == native["deadline_ms"]
    and pins == {p["table"]: p["version"] for p in card["settings"]["pinned_versions"]}
):
    sys.exit("local/native identity or status mismatch")

def matrix(records, digest, matched):
    cells = collections.Counter()
    results = {}
    for r in records:
        phase = "cold_requested" if r["rep"] == 0 else "warm_requested"
        if not matched(r) or r["phase"] != phase or r["cache_state"] != "unverified":
            sys.exit(f"invalid result or phase: {r['workload']}")
        value = {"sql_sha256": r["sql_sha256"], "digest": r[digest]}
        if results.setdefault(r["workload"], value) != value:
            sys.exit(f"non-repeatable digest: {r['workload']}")
        cells[(r["workload"], r["concurrency"], r["rep"])] += 1
    if cells != expected:
        sys.exit("incomplete or duplicated phase coverage")
    return results

actual = matrix(card["runs"], "actual_digest", lambda r: (
    r["oracle"] == "identical" and r["actual_digest"] == r["expected_digest"]
    and (r["workload"] not in {"W2", "W4"} or r["durable_export_parity"] == "front_door_verified_only")
))
baseline = matrix(native["attempts"], "digest", lambda r: (
    r["repeat_digest_match"] and r["durable_export_parity"] == "not_measured"
))
if actual != baseline:
    sys.exit("typed native/loopback digest mismatch")
print(json.dumps({
    "schema": "axon-local-matched-parity-v1", "source": card["source"],
    "fixture_sha256": card["fixture_sha256"], "pins": pins, "workloads": actual,
    "attempts_per_route": sum(expected.values()), "durable_export_parity": "not_measured",
}, indent=2))
