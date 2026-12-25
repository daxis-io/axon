"""Create small Parquet backing files for large, deterministic decoded results."""

import base64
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

# Whole-program guest fixtures. Keep the large refused layouts metadata-only in workerd.
ids = pq.read_table(single)["id"].to_pylist()
(scratch / "guest-row-ids.json").write_text(json.dumps(ids))
for name, count in [("guest-dim", 1), ("guest-one", 1), ("guest-three", 65)]:
    folder = scratch / name
    folder.mkdir()
    files = [(f"p-{i:03}.parquet", len(ids)) for i in range(count)]
    for filename, _ in files:
        (folder / filename).hardlink_to(single)
    delta_table(name, [("id", "long"), ("value", "string")], files)

def guest_fixture(name, table, schema, row_group_size=None):
    folder = scratch / name
    folder.mkdir()
    pq.write_table(table, folder / "p.parquet", row_group_size=row_group_size, use_dictionary=False)
    delta_table(name, schema, [("p.parquet", len(table))])

guest_fixture("guest-wide", pa.table({"payload": [b"a" * 4096] * 4096}), [("payload", "binary")])
guest_fixture("guest-groups", pa.table({"id": list(range(6200))}), [("id", "long")], 1)
columns = {f"c{i}": [i, i + 1] for i in range(260)}
guest_fixture("guest-columns", pa.table(columns), [(name, "long") for name in columns])

def varint(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)

# A single row group can exceed the compressed slice target while reporting a
# small decoded size. Force that footer shape; the guest must never scan it.
guest_fixture("guest-slice-bytes", pa.table({"id": list(range(10))}), [("id", "long")])
wide_path = scratch / "guest-slice-bytes/p.parquet"
file_bytes = wide_path.read_bytes()
footer_start = len(file_bytes) - 8 - int.from_bytes(file_bytes[-8:-4], "little")
footer = file_bytes[footer_start:-8]
column = pq.ParquetFile(wide_path).metadata.row_group(0).column(0)
prefix = b"\x16" + varint(2 * column.total_uncompressed_size) + b"\x16"
needle = prefix + varint(2 * column.total_compressed_size)
assert footer.count(needle) == 1
footer = footer.replace(needle, prefix + varint(2 * ((32 << 20) + 1)))
wide_path.write_bytes(file_bytes[:footer_start] + footer + len(footer).to_bytes(4, "little") + b"PAR1")
assert pq.ParquetFile(wide_path).metadata.row_group(0).column(0).total_compressed_size > 32 << 20
delta_table("guest-slice-bytes", [("id", "long")], [("p.parquet", 10)])

# A complete projected slice for the CPU/Worker-RSS proof, sent straight to
# the real WASM so Ballista shuffle and native Arrow decoding are excluded.
import struct
import zlib

def cpu_task(name, schema, group_rows, deleted=0):
    folder = scratch / name
    physical = dict(type="struct", fields=[
        dict(name=column, type=kind, nullable=True, metadata={}) for column, kind in schema
    ])
    dv = None
    if deleted:
        # Portable RoaringTreemap with one high-32-bit key and a consecutive
        # selection of evenly spaced deleted rows. Containers use the portable no-run format.
        chunks = []
        descriptors = []
        containers = {}
        for index in range(deleted):
            key, value = divmod(index * (32 * group_rows) // deleted, 65536)
            containers.setdefault(key, []).append(value)
        for key, values in containers.items():
            count = len(values)
            descriptors.append(struct.pack("<HH", key, count - 1))
            if count <= 4096:
                chunks.append(struct.pack(f"<{count}H", *values))
            else:
                bitmap = bytearray(8192)
                for value in values:
                    bitmap[value // 8] |= 1 << (value % 8)
                chunks.append(bytes(bitmap))
        offset = 8 + 8 * len(chunks)
        offsets = []
        for chunk in chunks:
            offsets.append(struct.pack("<I", offset))
            offset += len(chunk)
        portable = (struct.pack("<IQIII", 1681511377, 1, 0, 12346, len(chunks))
                    + b"".join(descriptors + offsets + chunks))
        (folder / "deleted.bin").write_bytes(b"\x01" + struct.pack(">I", len(portable))
                                           + portable + struct.pack(">I", zlib.crc32(portable)))
        dv = dict(storageType="p", pathOrInlineDv=f"s3://tables/fixtures/{name}/deleted.bin",
                  offset=1, sizeInBytes=len(portable), cardinality=deleted)
    root = f"s3://tables/fixtures/{name}/"
    data = folder / "data.parquet"
    desc = pq.ParquetFile(data).metadata
    assert desc.num_row_groups == 32
    assert sum(desc.row_group(i).column(j).total_compressed_size
               for i in range(32) for j in range(desc.num_columns)) <= 32 << 20
    task = dict(contract_version=1, query_id="guest-cpu", task_id=name, attempt=0,
                table=dict(root_uri=root, snapshot_version=0, column_mapping_mode="None",
                           reader_features=["deletionVectors"] if deleted else []),
                physical_schema=physical, logical_schema=physical, projection=[col for col, _ in schema],
                physical_predicate=None, residual_filter=None, aggregate=None,
                files=[dict(path=root + data.name, size=data.stat().st_size, modification_time=1,
                            num_records=32 * group_rows, partition_values={}, deletion_vector=dv, transform=None,
                            row_groups=[dict(index=i, first_row_index=i * group_rows, num_rows=group_rows)
                                        for i in range(32)])],
                limits=dict(max_buffered_bytes=16 << 20, max_groups=1024,
                            max_output_bytes=1 << 30, deadline_ms=75_000))
    (folder / "task.json").write_text(json.dumps({"task": task, "rows": 32 * group_rows - deleted}))

mixed_rows = 32768
mixed = pa.table({
    **{f"n{i}": pa.array([((row // 64) * (i + 1)) % 8192 for row in range(mixed_rows)], type=pa.int64())
       for i in range(8)},
    **{f"s{i}": pa.array([f"{(row // 8) % 113:04}".ljust(44, chr(65 + i)) for row in range(mixed_rows)])
       for i in range(8)},
})
mixed_schema = [(f"n{i}", "long") for i in range(8)] + [(f"s{i}", "string") for i in range(8)]
for codec in ("snappy", "zstd"):
    name = f"cpu-mixed-{codec}"
    (scratch / name).mkdir()
    with pq.ParquetWriter(scratch / name / "data.parquet", mixed.schema,
                          compression=codec, use_dictionary=False) as writer:
        for _ in range(32):
            writer.write_table(mixed)
    cpu_task(name, mixed_schema, mixed_rows)

for percent in (1, 30):
    name = f"cpu-dv{percent}"
    (scratch / name).mkdir()
    (scratch / name / "data.parquet").hardlink_to(scratch / "cpu-mixed-zstd/data.parquet")
    cpu_task(name, mixed_schema, mixed_rows, 32 * mixed_rows * percent // 100)

name = "cpu-dictionary"
(scratch / name).mkdir()
dict_rows = 8192
dictionary = pa.table({"text": [f"{row % 8}".ljust(4032, "x") for row in range(dict_rows)]})
with pq.ParquetWriter(scratch / name / "data.parquet", dictionary.schema,
                      compression="zstd", use_dictionary=True) as writer:
    for _ in range(32):
        writer.write_table(dictionary)
cpu_task(name, [("text", "string")], dict_rows)

# The log encodes the literal percent, plus, space and UTF-8 bytes separately.
from urllib.parse import quote

special_name = "guest-sp ace-é+%"
special_path = "part-sp ace-é+%.parquet"
(scratch / special_name).mkdir()
(scratch / special_name / special_path).hardlink_to(single)
delta_table(special_name, [("id", "long"), ("value", "string")], [(special_path, len(ids))])
special_log = scratch / special_name / log_path
special_actions = [json.loads(line) for line in special_log.read_text().splitlines()]
next(action["add"] for action in special_actions if "add" in action)["path"] = quote(special_path, safe="")
special_log.write_text("".join(json.dumps(action) + "\n" for action in special_actions))

# Identical file contents make the native and Ballista streams comparable in
# any file order. The last value adds 120 bytes per file, so pairs of files
# fill whole 8 MiB parts including the guest's Arrow framing.
row = random.Random(0xC378).randbytes(4091)
upload_table = pa.table({
    "id": pa.array(range(1024), type=pa.int64()),
    "payload": pa.array([row] * 1023 + [row + bytes(120)], type=pa.binary()),
})
for name, files_count in [("guest-publish-data", 8), ("guest-publish-memory", 256)]:
    folder = scratch / name
    folder.mkdir()
    files = [(f"part-{i:03}.parquet", 1024) for i in range(files_count)]
    pq.write_table(upload_table, folder / files[0][0], compression="ZSTD", use_dictionary=False)
    for file, _ in files[1:]:
        (folder / file).hardlink_to(folder / files[0][0])
    delta_table(name, [("id", "long"), ("payload", "binary")], files)

# 8,192 distinct keys make the ordered result comparable row for row.
# One sort batch contains more than 8 MiB of view data, but each row is small.
name = "guest-publish-views"
folder = scratch / name
folder.mkdir()
files = [(f"part-{i:03}.parquet", 1024) for i in range(8)]
for i, (file, _) in enumerate(files):
    keys = range(i, 8192, len(files))
    table = pa.table({
        "id": pa.array(keys, type=pa.int64()),
        "body": pa.array([f"{key:04d}" + "x" * 1100 for key in keys], type=pa.string()),
    })
    pq.write_table(table, folder / file, compression="ZSTD", use_dictionary=False)
delta_table(name, [("id", "long"), ("body", "string")], files)

# Keep individual scan frames under 4 MiB while making the sorted view
# buffers exceed 16 MiB even after Flight's LZ4 compression.
name = "guest-publish-wide-views"
folder = scratch / name
folder.mkdir()
rng = random.Random(378)
for i, (file, _) in enumerate(files):
    keys = range(i, 8192, len(files))
    table = pa.table({
        "id": pa.array(keys, type=pa.int64()),
        "body": pa.array([base64.b64encode(rng.randbytes(2760)).decode("ascii") for _ in keys]),
    })
    pq.write_table(table, folder / file, compression="ZSTD", use_dictionary=False)
delta_table(name, [("id", "long"), ("body", "string")], files)
