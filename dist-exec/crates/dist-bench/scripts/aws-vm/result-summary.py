"""Accept only the bounded native terminal summary, never raw VM stdout in a receipt."""
import json
import re
import sys

fixture, revision, binary_sha, bucket, ssm_status = sys.argv[1:]
expected_ids = "W1 W2 W3 W4 J B S O K R".split()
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


try:
    require(len(stdout) <= 24_000 and len(lines) == 1 and len(lines[0]) <= 16_384)
    doc = json.loads(lines[0])
    require(set(doc) == {
        "schema", "source", "fixture_sha256", "status", "attempt_count",
        "attempts_sha256", "attempts_path", "concurrency", "warm_reps", "pins", "workloads",
    })
    require(doc["schema"] == "axon-native-baseline-summary-v1")
    source = doc["source"]
    require(set(source) == {"revision", "binary_sha256"})
    require(source["revision"] == revision and source["binary_sha256"] == binary_sha)
    require(doc["fixture_sha256"] == fixture and hex64(doc["attempts_sha256"]))
    require(re.fullmatch(r"/var/tmp/axon-native-baseline\.[A-Za-z0-9]{8}/attempts\.json", doc["attempts_path"]))
    require(doc["status"] in {"completed", "failed"})
    require(doc["status"] == ("completed" if ssm_status == "Success" else "failed"))
    levels, reps = doc["concurrency"], doc["warm_reps"]
    require(levels in ([1, 8], [8, 1]) and all(integer(c) for c in levels) and integer(reps) and 1 <= reps <= 20)
    per_workload = sum(levels) * (reps + 1)
    require(integer(doc["attempt_count"]))
    require(doc["pins"] is not None or doc["attempt_count"] == 0)
    if doc["pins"] is not None:
        require(len(doc["pins"]) == 2)
        for (name, uri, pin), expected in zip(doc["pins"], ["fact", "dim"]):
            require(name == expected and uri == f"s3://{bucket}/{name}/" and integer(pin))
    results = doc["workloads"]
    require(isinstance(results, list) and 0 <= len(results) <= len(expected_ids))
    if doc["status"] == "completed":
        require(len(results) == len(expected_ids))
    attempts = 0
    for index, result in enumerate(results):
        require(set(result) == {"workload", "sql_sha256", "digest", "attempted", "complete"})
        require(result["workload"] == expected_ids[index] and hex64(result["sql_sha256"]))
        require(type(result["complete"]) is bool)
        require(integer(result["attempted"]) and 0 < result["attempted"] <= per_workload)
        if result["complete"]:
            require(result["attempted"] == per_workload and result["digest"] is not None)
        else:
            require(index == len(results) - 1 and doc["status"] == "failed")
        attempts += result["attempted"]
        digest = result["digest"]
        if digest is not None:
            require(set(digest) == {"rows", "types", "value"} and integer(digest["rows"]))
            require(re.fullmatch(r"(multiset:[0-9a-f]{48}|sequence:[0-9a-f]{64})", digest["value"]))
            require(isinstance(digest["types"], list) and 1 <= len(digest["types"]) <= 10)
            require(all(re.fullmatch(r"[A-Za-z0-9µ_, ()+\"/-]{1,80}", t) for t in digest["types"]))
    require(attempts == doc["attempt_count"])
    print(json.dumps(doc, ensure_ascii=True, separators=(",", ":")))
except (TypeError, ValueError, KeyError, IndexError):
    sys.exit(1)
