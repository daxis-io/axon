"""Independently verify the joined fixture, immutable references, and the Arrow response."""
import hashlib
import io
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

root = Path(sys.argv[1])
proof = json.loads((root / "capture-joined-exchange.json").read_text())
rows = proof["journal"]["execution"]
objects = {row["key"]: bytes.fromhex(row["body_hex"]) for row in rows}
digest = lambda body: hashlib.sha256(body).hexdigest()


def verified(ref):
    body = objects[ref["key"]]
    assert ref["bytes"] == len(body)
    assert ref["checksum"] == {"algorithm": "sha256", "value": digest(body)}
    return body


counts = []
active = set()
for log in sorted((root / "fixture" / "_delta_log").glob("*.json")):
    for raw in log.read_text().splitlines():
        action = json.loads(raw)
        if "add" in action:
            active.add(action["add"]["path"])
        if "remove" in action:
            active.remove(action["remove"]["path"])
    counts.append(sum(pq.ParquetFile(root / "fixture" / path).metadata.num_rows for path in active))
assert counts == [10, 20]

published = json.loads(bytes.fromhex(rows[-1]["body_hex"]))["state"]["Published"]
native, = proof["nativeCalls"]
assert native["complete"] and native["status"] == 200
assert native["bodySha256"] == proof["journal"]["exchange"]["native_task"]
partial = native["task"]["task"]["RunPartition"]["inputs"][0]["seal"]
for stage, ref in [("partial", partial), ("final", published["seal"])]:
    seal = json.loads(verified(ref))
    assert seal["stage_id"] == stage
    winner, = seal["winners"]
    assert winner["fence"] == 1 and winner["invocation_id"] == "f1-i1"
    receipt_ref = winner["receipt"]
    receipt = json.loads(verified(receipt_ref["receipt"]))
    identity = receipt["identity"]
    assert (identity["execution_id"], identity["plan_digest"], identity["stage_id"]) == (
        seal["execution_id"], seal["plan_digest"], stage)
    assert identity["task_id"] == winner["task_id"]
    assert identity["fence"] == winner["fence"] and identity["invocation_id"] == winner["invocation_id"]
    page = json.loads(verified(receipt["first_page"]))
    assert page["identity"] == identity and page["page"] == 0 and page["next"] is None
    entry, = page["entries"]
    part = verified(entry)
    assert entry["partition"] == entry["sequence"] == 0 and entry["rows"] == 1
    assert receipt["totals"] == receipt_ref["totals"] == {
        "parts": 1, "rows": 1, "bytes": len(part), "pages": 1,
    }
    assert seal["totals"] == {"tasks": 1, "parts": 1, "rows": 1, "bytes": len(part)}
    if stage == "partial":
        assert entry["codec"] == "AggStateV1" and len(part) == 200
    else:
        assert entry["codec"] == "Parquet" and len(part) <= 4096
        # This is one in-memory file, so keep its read synchronous through interpreter shutdown.
        final = pq.ParquetFile(io.BytesIO(part)).read(use_threads=False)
        assert final.to_pylist() == [{"row_count": 10}]

arrow = (root / "result.arrow").read_bytes()
assert digest(arrow) == "82db6865204309f5e22c7c4881791e3e20b7675d72128a28b514ebf925637024"
table = pa.ipc.open_stream(arrow).read_all()
assert table.schema == pa.schema([pa.field("row_count", pa.int64(), nullable=False)])
assert table.to_pylist() == [{"row_count": counts[0]}]
print(json.dumps({"snapshot_counts": counts, "row_count": table["row_count"][0].as_py(),
                  "arrow_sha256": digest(arrow), "arrow_bytes": len(arrow),
                  "published_seal": published["seal"]}, indent=2))
