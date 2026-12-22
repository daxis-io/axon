"""Accept only the bounded native terminal summary, never raw VM stdout in a receipt."""
import json
import re
import sys

fixture, revision, binary_sha, fixture_root, fixture_prefix, fact_version, dim_version, ssm_status = sys.argv[1:9]
mode = sys.argv[9] if len(sys.argv) >= 10 else "matrix"
smoke = mode == "tiny-w1-smoke"
join_focus = mode == "1g-j-c8-focus"
w1_sql_sha256 = "afc9bb7162995efe8d07090cf2f56ff7f14ea509b0641298c9a6022c70a13f7f"
j_sql_sha256 = "343b205bc7bafa949ad29b11ff47c4c79fe37bb250791165537aa7b3693f0bac"
widths = {"W1": 3, "W2": 10, "W3": 3, "W4": 4, "J": 6, "B": 4, "S": 4, "O": 3, "K": 3, "R": 4}
expected_ids = ["W1"] if smoke else ["J"] if join_focus else list(widths)
prefix = b"AXON_NATIVE_RECEIPT "
stdout = sys.stdin.buffer.read(24_001)
lines = [line[len(prefix):] for line in stdout.splitlines() if line.startswith(prefix)]


def require(condition):
    if not condition:
        raise ValueError("invalid result summary")


def hex64(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value)


def integer(value):
    return type(value) is int and value >= 0


def unique_object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


try:
    require(mode in ("matrix", "tiny-w1-smoke", "1g-j-c8-focus"))
    require(len(sys.argv) == 12 if join_focus else len(sys.argv) in (9, 10))
    require(len(stdout) <= 24_000 and len(lines) == 1 and len(lines[0]) <= 16_384)
    doc = json.loads(lines[0], object_pairs_hook=unique_object)
    fields = {
        "schema", "source", "fixture_sha256", "fixture_prefix", "status", "attempt_count",
        "attempts_sha256", "attempts_path", "concurrency", "warm_reps", "deadline_ms", "pins", "workloads",
    }
    if smoke or join_focus:
        fields.add("mode")
        tier = "1g/" if join_focus else "tiny/"
        require(doc["mode"] == mode and (fixture_prefix, fact_version, dim_version) == (tier, "0", "0"))
    if join_focus:
        fields.update(("memory_bytes", "spill_bytes"))
        for key, expected, limit in zip(("memory_bytes", "spill_bytes"), sys.argv[10:], (8 << 30, 64 << 30)):
            require(integer(doc[key]) and doc[key] == int(expected) and 1 <= doc[key] <= limit)
    require(set(doc) == fields)
    require(doc["schema"] == "axon-native-baseline-summary-v1")
    source = doc["source"]
    require(set(source) == {"revision", "tracked_tree", "binary_sha256"})
    require(source["revision"] == revision and source["binary_sha256"] == binary_sha and source["tracked_tree"] == "clean")
    require(doc["fixture_sha256"] == fixture and doc["fixture_prefix"] == fixture_prefix and hex64(doc["attempts_sha256"]))
    require(re.fullmatch(r"/var/tmp/axon-native-baseline\.[A-Za-z0-9]{8}/attempts\.json", doc["attempts_path"]))
    require(doc["status"] in {"completed", "failed"})
    require(doc["status"] == ("completed" if ssm_status == "Success" else "failed"))
    levels, reps = doc["concurrency"], doc["warm_reps"]
    require(all(integer(c) for c in levels) and integer(reps))
    if smoke:
        require(levels == [1] and reps == 0)
    elif join_focus:
        require(levels == [8] and reps == 1)
    else:
        require(levels in ([1], [8], [1, 8], [8, 1]) and 1 <= reps <= 20)
    require(integer(doc["deadline_ms"]) and 1 <= doc["deadline_ms"] <= 1_800_000)
    cell_ends = set()
    per_workload = 0
    for c in levels:
        for _ in range(reps + 1):
            per_workload += c
            cell_ends.add(per_workload)
    require(integer(doc["attempt_count"]))
    require(doc["pins"] is not None or doc["attempt_count"] == 0)
    if doc["pins"] is not None:
        require(len(doc["pins"]) == 2)
        for (name, uri, pin), (table, version) in zip(doc["pins"], (("fact", fact_version), ("dim", dim_version))):
            require(name == table and uri == f"{fixture_root}{table}/" and integer(pin) and pin == int(version))
    results = doc["workloads"]
    require(isinstance(results, list) and 0 <= len(results) <= len(expected_ids))
    if doc["status"] == "completed":
        require(len(results) == len(expected_ids))
    attempts = 0
    for index, result in enumerate(results):
        require(set(result) == {"workload", "sql_sha256", "digest", "attempted", "complete"})
        require(result["workload"] == expected_ids[index] and hex64(result["sql_sha256"]))
        if smoke:
            require(result["sql_sha256"] == w1_sql_sha256)
        if join_focus:
            require(result["sql_sha256"] == j_sql_sha256)
        require(type(result["complete"]) is bool)
        require(integer(result["attempted"]) and result["attempted"] in cell_ends)
        if result["complete"]:
            require(result["attempted"] == per_workload and result["digest"] is not None)
        else:
            require(index == len(results) - 1 and doc["status"] == "failed")
        attempts += result["attempted"]
        digest = result["digest"]
        if digest is not None:
            require(set(digest) == {"rows", "types", "value"} and integer(digest["rows"]))
            pattern = r"sequence:[0-9a-f]{64}" if result["workload"] in {"O", "K"} else r"multiset:[0-9a-f]{48}"
            require(re.fullmatch(pattern, digest["value"]))
            require(isinstance(digest["types"], list) and len(digest["types"]) == widths[result["workload"]])
            require(all(isinstance(t, str) and 1 <= len(t) <= 80 and t.isprintable() for t in digest["types"]))
            if smoke:
                require(digest["types"] == ["Int64", "Int64", "Int64"])
            if join_focus:
                require(digest["types"] == ["Int64", "Int64", "Decimal128(28, 4)", "Int64", "Int64", "Utf8"])
    require(attempts == doc["attempt_count"])
    require(doc["status"] == "completed" or not results or not results[-1]["complete"])
    print(json.dumps(doc, ensure_ascii=True, separators=(",", ":")))
except (TypeError, ValueError, KeyError, IndexError):
    sys.exit(1)
