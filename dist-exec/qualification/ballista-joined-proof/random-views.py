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
