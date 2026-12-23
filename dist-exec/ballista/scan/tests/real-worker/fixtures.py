"""Create small Parquet backing files for large, deterministic decoded results."""

import importlib.util
import json
from pathlib import Path
import random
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

rows, width = 1024, 3840
rng = random.Random(0xA80)
# Fresh full-byte entropy in every row keeps the Arrow shuffle incompressible.
table = pa.table({
    "id": pa.array(range(rows), type=pa.int64()),
    "payload": pa.array([rng.randbytes(width) for _ in range(rows)], type=pa.binary()),
})
parquet = scratch / "memory360/part-000.parquet"
parquet.parent.mkdir()
pq.write_table(table, parquet, row_group_size=rows,
               compression="NONE", use_dictionary=False)
for mib in (360, 720, 1440):
    name = f"memory{mib}"
    path = scratch / name
    path.mkdir(exist_ok=True)
    files = [(f"part-{i:03}.parquet", rows) for i in range(mib // 360 * 96)]
    for file, _ in files:
        destination = path / file
        if destination != parquet:
            destination.hardlink_to(parquet)
    delta_table(name, [("id", "long"), ("payload", "binary")], files)

cpu = scratch / "cpu32"
cpu.mkdir()
cpu_rng = random.Random(0x32A80)
cpu_table = pa.table({
    "id": pa.array(range(rows), type=pa.int64()),
    "payload": pa.array([cpu_rng.randbytes(4064) for _ in range(rows)], type=pa.binary()),
})
cpu_files = [(f"slice-{i:02}.parquet", rows) for i in range(8)]
for name, _ in cpu_files:
    pq.write_table(cpu_table, cpu / name, row_group_size=rows,
                   compression="ZSTD", compression_level=3, use_dictionary=False)
delta_table("cpu32", [("id", "long"), ("payload", "binary")], cpu_files)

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
