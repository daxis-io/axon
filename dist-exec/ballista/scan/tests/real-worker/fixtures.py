"""Create small Parquet backing files for large, deterministic decoded results."""

import importlib.util
import json
from pathlib import Path
import shutil
import sys

import pyarrow as pa
import pyarrow.parquet as pq

scratch = Path(sys.argv[1])
crates = Path(__file__).resolve().parents[4] / "crates"
fixture_dir = crates / "scan-coordinator/tests/data"
shared = importlib.util.spec_from_file_location(
    "stream_fixtures", crates / "scan-leaf-worker/tests/workerd_stream.py"
)
fixtures = importlib.util.module_from_spec(shared)
shared.loader.exec_module(fixtures)
fixtures.generate(scratch)

for name in ("multi-rg-dv", "basic_partitioned", "data-reader-timestamp_ntz"):
    shutil.copytree(fixture_dir / name, scratch / name)


def delta_table(name, schema, files):
    path = scratch / name
    (path / "_delta_log").mkdir(parents=True, exist_ok=True)
    actions = [
        dict(protocol=dict(minReaderVersion=1, minWriterVersion=2)),
        dict(metaData=dict(
            id=name, format=dict(provider="parquet", options={}),
            partitionColumns=[], configuration={},
            schemaString=json.dumps(dict(type="struct", fields=[
                dict(name=field, type=kind, nullable=True, metadata={})
                for field, kind in schema
            ])),
        )),
    ]
    for filename, rows in files:
        actions.append(dict(add=dict(
            path=filename, size=(path / filename).stat().st_size,
            modificationTime=1, dataChange=True, partitionValues={},
            stats=json.dumps(dict(numRecords=rows)),
        )))
    (path / "_delta_log/00000000000000000000.json").write_text(
        "".join(json.dumps(action) + "\n" for action in actions)
    )


schema = [("id", "long"), ("payload", "string")]
delta_table("empty", schema, [])

many = scratch / "many"
many.mkdir()
single = scratch / "multi-rg-dv/part-00001-single-rg.snappy.parquet"
files = []
for index in range(130):
    name = f"part-{index:03}.parquet"
    shutil.copyfile(single, many / name)
    files.append((name, 10))
delta_table("many", [("id", "long"), ("value", "string")], files)

memory = scratch / "memory"
memory.mkdir()
rows, width = 1024, 3840
table = pa.table({
    "id": pa.array(range(rows), type=pa.int64()),
    "payload": pa.array([f"{i:04}".ljust(width, "x") for i in range(rows)]),
})
pq.write_table(table, memory / "part-000.parquet", row_group_size=rows,
               compression="snappy", use_dictionary=False)
files = [("part-000.parquet", rows)]
for index in range(1, 192):
    name = f"part-{index:03}.parquet"
    shutil.copyfile(memory / "part-000.parquet", memory / name)
    files.append((name, rows))
delta_table("memory", schema, files)

shutil.copytree(scratch / "slow", scratch / "private-stage-c-root-canary")
partitioned = fixture_dir / "basic_partitioned"
oversized = scratch / "oversized"
(oversized / "_delta_log").mkdir(parents=True)
log_path = "_delta_log/00000000000000000000.json"
actions = [json.loads(line) for line in (partitioned / log_path).read_text().splitlines()]
addition = next(action for action in actions if "add" in action)
file = addition["add"]["path"]
(oversized / file).parent.mkdir(parents=True, exist_ok=True)
shutil.copyfile(partitioned / file, oversized / file)
addition["add"]["partitionValues"]["letter"] = "x" * (1 << 20)
(oversized / log_path).write_text("".join(
    json.dumps(action) + "\n" for action in [*actions[:2], addition]
))
