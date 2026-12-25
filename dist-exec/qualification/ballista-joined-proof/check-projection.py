"""Check that a published projection holds exactly the rows of its source, in any order."""

from collections import Counter
import hashlib
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

source, saved = map(Path, sys.argv[1:])
expected, received = Counter(), Counter()


def count(rows, column):
    rows.update(hashlib.blake2b(value, digest_size=16).digest() for value in column.to_pylist())


for file in sorted(source.glob("*.parquet")):
    count(expected, pq.read_table(file, columns=["payload"])["payload"])
for number in range(len(list(saved.iterdir()))):
    with pa.ipc.open_stream(saved / f"{number}.arrow") as reader:
        assert reader.schema == pa.schema([("payload", pa.binary())]), reader.schema
        for batch in reader:
            count(received, batch.column(0))
assert len(expected) == expected.total(), "source rows are not distinct"
assert received == expected, "published rows differ from the source"
print(f"{expected.total()} distinct rows match")
