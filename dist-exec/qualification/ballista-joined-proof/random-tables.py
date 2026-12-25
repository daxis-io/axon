"""Make the view-sort fixture hard to compress, keeping its Delta schema."""

import base64
import json
from pathlib import Path
import random
import sys

import pyarrow as pa
import pyarrow.parquet as pq

fixtures = Path(sys.argv[1])
source = fixtures / "guest-publish-views"
target = fixtures / "joined-random-text"
log = Path("_delta_log/00000000000000000000.json")
(target / log.parent).mkdir(parents=True)
rng = random.Random(0x4C)
actions = [json.loads(line) for line in (source / log).read_text().splitlines()]
for action in actions:
    if "metaData" in action:
        action["metaData"]["id"] = target.name
    if "add" not in action:
        continue
    file = action["add"]["path"]
    ids = pq.read_table(source / file, columns=["id"])["id"]
    # About 9 MiB of view data per 8,192-row sort batch, below the 16 MiB Flight limit.
    body = [base64.b64encode(rng.randbytes(825)).decode("ascii") for _ in range(len(ids))]
    pq.write_table(pa.table({"id": ids, "body": body}), target / file, compression="ZSTD",
                   use_dictionary=False)
    action["add"]["size"] = (target / file).stat().st_size
(target / log).write_text("".join(json.dumps(action) + "\n" for action in actions))


def random_table(name, files, groups, width=1900):
    """Every row differs, and 8,192 rows stay below Flight's 16 MiB limit."""
    folder = fixtures / name
    (folder / log.parent).mkdir(parents=True)
    schema = json.dumps(dict(type="struct", fields=[
        dict(name=field, type=kind, nullable=True, metadata={}) for field, kind in [("id", "long"), ("payload", "binary")]
    ]))
    lines = [dict(protocol=dict(minReaderVersion=1, minWriterVersion=2)),
             dict(metaData=dict(id=name, format=dict(provider="parquet", options={}), partitionColumns=[],
                                configuration={}, schemaString=schema))]
    rows = groups * 1024
    for number in range(files):
        file = folder / f"part-{number:03}.parquet"
        table = pa.table({
            "id": pa.array(range(number, rows * files, files), type=pa.int64()),
            "payload": pa.array([rng.randbytes(width) for _ in range(rows)], type=pa.binary()),
        })
        pq.write_table(table, file, row_group_size=1024, compression="NONE", use_dictionary=False)
        lines.append(dict(add=dict(path=file.name, size=file.stat().st_size, modificationTime=1, dataChange=True,
                                   partitionValues={}, stats=json.dumps(dict(numRecords=rows)))))
    (folder / log).write_text("".join(json.dumps(line) + "\n" for line in lines))


random_table("joined-random-rows", files=8, groups=8)
# One small file that keeps half of the rows, so the join returns about 62 MB.
random_table("joined-random-keys", files=1, groups=32, width=8)
# About 870 MB. A part holds 4,096 of these rows and a result holds 128 parts, so 1 GiB cannot fit.
random_table("joined-random-bulk", files=112, groups=4)
