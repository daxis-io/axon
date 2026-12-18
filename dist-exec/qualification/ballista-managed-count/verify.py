"""Independently check the joined result against sealed objects and Delta v0/v1."""
from hashlib import sha256
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

run = Path(sys.argv[1])
joined = json.loads((run / "joined.json").read_bytes())
assignment = joined["assignment"]
execution = assignment["execution"]
inventory = joined["inventory"]
root = joined["outputUri"] + "x/" + execution + "/"
read = lambda key: (run / "objects" / inventory[key]).read_bytes()
digest = lambda blob: sha256(blob).hexdigest()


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
    if stage == "partial":
        scan = task["task"]["ScanToObjects"]["scan"]
        assert scan["table"]["snapshot_version"] == 0
        assert scan["table"]["root_uri"] == joined["tableUri"] and len(scan["files"]) == 1
    else:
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
    for line in (source / "_delta_log" / f"{version:020}.json").read_text().splitlines():
        action = json.loads(line)
        if "add" in action:
            path = action["add"]["path"]
            active[path] = pq.ParquetFile(source / path).metadata.num_rows
        if "remove" in action:
            del active[action["remove"]["path"]]
    counts.append(sum(active.values()))
assert counts == [10, 20]
receipt = {
    "runtime": joined["runtime"],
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
(run / "receipt.json").write_text(text)
print(text, end="")
