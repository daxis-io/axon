"""Independently check the joined result against sealed objects and Delta v0/v1."""
from hashlib import sha256
import json
from pathlib import Path
import sys

if sys.version_info < (3, 11) or not __debug__:
    raise SystemExit("requires Python 3.11+ with assertions enabled")

import pyarrow as pa
import pyarrow.parquet as pq

if pa.__version__ != "22.0.0":
    raise SystemExit("requires PyArrow 22.0.0")


def digest(blob):
    return sha256(blob).hexdigest()


HERE = Path(__file__).resolve().parent
PINS_BYTES = (HERE / "inputs-macos-arm64.json").read_bytes()
PINS = json.loads(PINS_BYTES)
FIXTURE_PREFIX = "dist-exec/crates/scan-leaf/tests/data/table-without-dv-small/"
RUN_INPUT_FIELDS = ("qualification_head", "worker_config_source_sha256", "spend_guard_sha256",
                    "executor_binding_sha256", "receiver_profile_sha256", "stopped_receiver_profile_sha256",
                    "observed_leaf_source_sha256")


def expected_input_checks():
    pins = PINS["checks"]
    links = (HERE / "retained-macos.sha256").read_bytes()
    assert digest(links) == pins["adapter_inputs"]["retained-macos.sha256"]
    return {
        "input_pins_sha256": digest(PINS_BYTES),
        "axon_base": pins["axon_base"],
        "axon_base_files": pins["axon_base_files"],
        "ballista_checkout": pins["ballista_checkout"],
        "adapter_inputs": pins["adapter_inputs"],
        "retained_link_inputs": {name: sha for sha, name in map(str.split, links.decode().splitlines())},
        "verified_binaries": pins["binary_sha256"],
        "verified_leaf_files": pins["leaf_files"],
        "tools": pins["tools"],
        "adapter_self_check": "passed",
    }


def verify_input_checks(observed):
    expected = expected_input_checks()
    assert observed.keys() == expected.keys() | set(RUN_INPUT_FIELDS), "unexpected input check fields"
    for key, value in expected.items():
        assert observed[key] == value, f"input check mismatch: {key}"
    # Keep checked values and the run-specific identifiers the driver actually recorded.
    for key in RUN_INPUT_FIELDS:
        expected[key] = observed[key]
    return expected


def verify_isolation(launch, observed, joined_sha):
    assert launch == {
        "launcher": "/usr/bin/sandbox-exec",
        "profile_sha256": PINS["checks"]["sandbox_profile_sha256"],
        "joined_sha256": joined_sha,
    }, "sandbox launch evidence does not match pinned profile and run"
    assert observed == {"unqualified_outbound": "denied", "non_loopback_bind": "EPERM"}, "sandbox observations missing"
    return {"configured": launch, "observed": observed}


def require_fixture_pin(file):
    assert file["sha256"] == PINS["checks"]["axon_base_files"][FIXTURE_PREFIX + file["path"]], "v0 fixture digest mismatch"


def require_file_identity(scan, file, table_uri, reads):
    planned, = scan["files"]
    expected_path = table_uri + file["path"]
    assert scan["table"]["root_uri"] == table_uri and scan["table"]["snapshot_version"] == 0
    assert (planned["path"], planned["size"], planned["num_records"]) == (
        expected_path, file["byte_size"], file["rows"]
    ), "planned v0 file does not match independent Delta fixture"
    manifest_read, part_read = reads
    prefix = table_uri.removeprefix("r2://tables/")
    assert (part_read["method"], part_read["key"], part_read["size"], part_read["sha256"]) == (
        "get", prefix + file["path"], file["byte_size"], file["sha256"]
    ), "TABLES object does not match independently counted Delta file"
    assert part_read["requested"] == {"offset": 0, "length": file["byte_size"]}
    assert (manifest_read["method"], manifest_read["key"]) == ("get", prefix + "_fixture.json")


def self_check():
    from copy import deepcopy

    def must_reject(check, message):
        try:
            check()
        except AssertionError as error:
            assert message in str(error)
        else:
            raise AssertionError(f"accepted {message}")

    checks = {**expected_input_checks(), **dict.fromkeys(RUN_INPUT_FIELDS, "test")}
    verify_input_checks(checks)
    must_reject(lambda: verify_input_checks({**checks, "verified_binaries": {}}), "input check mismatch")
    must_reject(lambda: verify_input_checks({**checks, **PINS["declared_build_provenance"]}), "unexpected input check fields")
    launch = {"launcher": "/usr/bin/sandbox-exec", "profile_sha256": "0" * 64, "joined_sha256": "test"}
    observations = {"unqualified_outbound": "denied", "non_loopback_bind": "EPERM"}
    must_reject(lambda: verify_isolation(launch, observations, "test"), "sandbox launch evidence")
    launch["profile_sha256"] = PINS["checks"]["sandbox_profile_sha256"]
    must_reject(lambda: verify_isolation(launch, {}, "test"), "sandbox observations missing")
    verify_isolation(launch, observations, "test")
    part, = (path.removeprefix(FIXTURE_PREFIX) for path in PINS["checks"]["axon_base_files"]
             if path.startswith(FIXTURE_PREFIX) and path.endswith(".parquet"))
    must_reject(lambda: require_fixture_pin({"path": part, "sha256": "0" * 64}), "v0 fixture digest mismatch")

    table_uri = "r2://tables/fixture/"
    file = {"path": "v0.parquet", "byte_size": 12, "sha256": digest(b"file"), "rows": 10}
    scan = {"table": {"root_uri": table_uri, "snapshot_version": 0}, "files": [
        {"path": table_uri + file["path"], "size": 12, "num_records": 10},
    ]}
    reads = [{"method": "get", "key": "fixture/_fixture.json"}, {
        "method": "get", "key": "fixture/v0.parquet", "size": 12, "sha256": file["sha256"],
        "requested": {"offset": 0, "length": 12},
    }]
    require_file_identity(scan, file, table_uri, reads)
    for key, value in (("path", table_uri + "v1.parquet"), ("size", 13), ("sha256", digest(b"other file"))):
        altered_scan, altered_reads = deepcopy((scan, reads))
        if key == "sha256":
            altered_reads[1][key] = value
        else:
            altered_scan["files"][0][key] = value
        try:
            require_file_identity(altered_scan, file, table_uri, altered_reads)
        except AssertionError:
            continue
        raise AssertionError(f"accepted contradictory file {key}")
    print("mismatched input checks, isolation evidence, fixture pin, scan path, size and TABLES digest rejected")


if sys.argv[1:] == ["--self-check"]:
    self_check()
    sys.exit(0)


run = Path(sys.argv[1])
joined_bytes = (run / "joined.json").read_bytes()
joined = json.loads(joined_bytes)
input_checks = verify_input_checks(joined["input_checks"])
isolation = verify_isolation(json.loads((run / "isolation-launch.json").read_bytes()),
                             joined["isolation"], digest(joined_bytes))
assignment = joined["assignment"]
execution = assignment["execution"]
inventory = joined["inventory"]
root = joined["outputUri"] + "x/" + execution + "/"
read = lambda key: (run / "objects" / inventory[key]).read_bytes()


def read_ref(item):
    blob = read(item["key"])
    assert len(blob) == item["bytes"]
    assert item["checksum"] == {"algorithm": "sha256", "value": digest(blob)}
    return blob


record_key, = (key for key in inventory if key.endswith("/_execution.json"))
record = json.loads(read(record_key))
assert record["execution_id"] == execution
assert record["deadline_at_ms"] == joined["receipt"]["deadline_at_ms"]
published = record["state"]["Published"]
assert published["stage_id"] == "final"
partial, final = joined["dispatches"]
dispatches = {"partial": partial, "final": final}
scan = partial["task"]["ScanToObjects"]["scan"]
seals = {}
parts = {}
for stage, task in dispatches.items():
    seal_key = record_key.removesuffix("_execution.json") + stage + "/_seal.json"
    blob = read(seal_key)
    seal = json.loads(blob)
    assert seal["execution_id"] == execution and seal["plan_digest"] == record["plan_digest"]
    assert seal["stage_id"] == stage and seal["output_root"] == root
    assert len(seal["winners"]) == seal["totals"]["parts"] == seal["totals"]["rows"] == 1
    winner, = seal["winners"]
    receipt = json.loads(read_ref(winner["receipt"]["receipt"]))
    identity = receipt["identity"]
    assert task["identity"] == identity
    assert task["deadline_at_ms"] == record["deadline_at_ms"]
    assert identity["execution_id"] == execution and identity["plan_digest"] == record["plan_digest"]
    assert identity["fence"] == 1 and identity["invocation_id"] == "f1-i1"
    if stage == "final":
        assert read_ref(published["seal"]) == blob
        reduce = task["task"]["RunPartition"]
        assert reduce["operator"]["FinalAggregate"]["spec"]["aggregate"]["aggs"] == [
            {"func": "CountStar", "column": None, "alias": "row_count"}
        ]
        input_, = reduce["inputs"]
        assert input_["input_root"] == root and input_["stage_id"] == "partial"
        assert digest(read_ref(input_["seal"])) == seals["partial"]
    assert receipt["totals"] == winner["receipt"]["totals"]
    for field in ("parts", "rows", "bytes"):
        assert receipt["totals"][field] == seal["totals"][field]
    page = json.loads(read_ref(receipt["first_page"]))
    assert page["identity"] == identity and page["next"] is None
    entry, = page["entries"]
    assert entry["partition"] == 0 and entry["rows"] == 1
    parts[stage] = read_ref(entry)
    assert len(parts[stage]) == seal["totals"]["bytes"]
    seals[stage] = digest(blob)

ipc = (run / "ballista-scratch/result.arrow").read_bytes()
assert len(ipc) <= 512 and len(parts["final"]) <= 64 * 1024
assert digest(ipc) == assignment["arrow_sha256"]
arrow = pa.ipc.open_stream(ipc).read_all()
parquet = pq.read_table(pa.BufferReader(parts["final"]))
assert arrow.schema == parquet.schema == pa.schema([pa.field("row_count", pa.int64(), nullable=False)])
assert arrow.to_pylist() == parquet.to_pylist() == [{"row_count": 10}]
assert json.loads((run / "client.log").read_bytes()) == {"row_count": 10}

source = run / "fixture"
active = {}
counts = []
for version in (0, 1):
    log = f"_delta_log/{version:020}.json"
    log_bytes = (source / log).read_bytes()
    for line in log_bytes.splitlines():
        action = json.loads(line)
        if "add" in action:
            path = action["add"]["path"]
            data = (source / path).read_bytes()
            assert action["add"]["size"] == len(data)
            active[path] = {"path": path, "byte_size": len(data), "sha256": digest(data),
                            "rows": pq.ParquetFile(pa.BufferReader(data)).metadata.num_rows}
        if "remove" in action:
            del active[action["remove"]["path"]]
    counts.append(sum(file["rows"] for file in active.values()))
    if version == 0:
        v0, = active.values()
        v0_log = {"path": log, "byte_size": len(log_bytes), "sha256": digest(log_bytes)}
assert counts == [10, 20]
require_fixture_pin(v0)
require_fixture_pin(v0_log)
require_file_identity(scan, v0, joined["tableUri"], joined["table_reads"])
manifest_bytes = joined["manifest_json"].encode()
manifest_sha = digest(manifest_bytes)
assert json.loads(manifest_bytes) == [v0_log, {key: v0[key] for key in ("path", "byte_size", "sha256")}]
binding = joined["fixture_binding"]
active_id = [0, [[v0["path"], v0["byte_size"], v0["sha256"]]]]
assert binding["active_snapshot_sha256"] == digest(json.dumps(active_id, separators=(",", ":")).encode())
assert binding["delta_version"] == assignment["snapshot_version"] == 0
assert binding["execution_id"] == execution and binding["table_uri"] == joined["tableUri"]
assert binding["manifest_sha256"] == assignment["manifest"] == manifest_sha
assert joined["tableUri"].split("/")[4] == manifest_sha
manifest_read = joined["table_reads"][0]
assert manifest_read["sha256"] == manifest_sha and manifest_read["size"] == len(manifest_bytes)
assert manifest_read["requested"] == {"offset": 0, "length": 16384}
receipt = {
    "input_checks": input_checks,
    "declared_build_provenance": {"status": "unverified", **PINS["declared_build_provenance"]},
    "isolation": isolation,
    "configured_services": joined["configured_services"],
    "verifier": {"python": sys.version.split()[0], "pyarrow": pa.__version__, "sha256": digest(Path(__file__).read_bytes())},
    "verified_v0_scan_file": v0,
    "ballista": joined["ballista"],
    "assignment": assignment,
    "standalone_replay": joined["replay"],
    "standalone_stop": joined["stopped"],
    "tables_reads": len(joined["table_reads"]),
    "count_dispatch_sha256": joined["events"][0]["sha256"],
    "arrow_bytes": len(ipc),
    "sealed_stages_sha256": seals,
    "sealed_final_part_sha256": digest(parts["final"]),
    "independent_delta_counts": counts,
}
text = json.dumps(receipt, indent=2) + "\n"
with (run / "receipt.json").open("x") as output:
    output.write(text)
print(text, end="")
