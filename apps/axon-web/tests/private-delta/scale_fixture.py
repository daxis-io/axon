"""Scale the pinned V2 checkpoint scaffold and predict each bounded Run from row IDs."""
import base64
from hashlib import sha256, shake_256
import json
from pathlib import PurePosixPath
import sys
from urllib.parse import quote

import pyarrow as pa
import pyarrow.parquet as pq

from check_ipc import check

ROWS = 8192
GROUP = 2048
TIMESTAMP = 1800000000000
BASE_FILES = 8
SELECT_IDS = (7 * ROWS - 1, 8 * ROWS)
LOGICAL = [["id", "long"], ["value", "string"]]


def payload_size(row_id):
    return 2 * (96 + row_id % 32)


def payload(row_id):
    return shake_256(str(row_id).encode()).hexdigest(payload_size(row_id) // 2)


def file_key(index):
    return f"scale%part-{index:02d}.parquet"


def parquet(rows, schema, **options):
    output = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), output, **options)
    return output.getvalue().to_pybytes()


def build(paths, root, read):
    def shape(key):
        return pq.ParquetFile(pa.BufferReader(read(root + key))).read(use_threads=False)

    objects = {}
    inventory = []
    adds = []
    for i in range(BASE_FILES + 1):
        start, end = i * ROWS, (i + 1) * ROWS
        key = file_key(i)
        content = parquet(
            [{"id": j, "value": payload(j)} for j in range(start, end)],
            pa.schema([("id", pa.int64()), ("value", pa.string())]),
            row_group_size=GROUP, use_dictionary=False, compression="NONE",
        )
        objects[key] = content
        meta = pq.read_metadata(pa.BufferReader(content))
        assert meta.num_rows == ROWS and meta.num_row_groups == ROWS // GROUP
        inventory.append({
            "path": key, "rows": meta.num_rows, "rowGroups": meta.num_row_groups,
            "footerStart": len(content) - meta.serialized_size - 8,
        })
        adds.append({
            "path": quote(key), "size": len(content), "partitionValues": {},
            "modificationTime": TIMESTAMP, "dataChange": True,
            "stats": json.dumps({
                "numRecords": ROWS, "minValues": {"id": start}, "maxValues": {"id": end - 1},
                "nullCount": {"id": 0, "value": 0}, "tightBounds": True,
            }, separators=(",", ":")),
        })

    sidecar_key = next(key for key in paths if "/_sidecars/" in key)
    sidecar = shape(sidecar_key)
    objects[sidecar_key] = parquet([{"add": add} for add in adds[:BASE_FILES]], sidecar.schema)
    checkpoint_key = next(key for key in paths if ".checkpoint." in key and key != sidecar_key)
    checkpoint = shape(checkpoint_key)
    rows = checkpoint.to_pylist()
    for row in rows:
        if row.get("sidecar"):
            assert row["sidecar"]["path"] == PurePosixPath(sidecar_key).name
            row["sidecar"]["sizeInBytes"] = len(objects[sidecar_key])
        if row.get("checkpointMetadata"):
            # Spark's optional tags describe the old sidecar. The new action carries its size.
            row["checkpointMetadata"]["tags"] = None
    objects[checkpoint_key] = parquet(rows, checkpoint.schema)
    removed_key = file_key(BASE_FILES - 1)
    tail = {
        6: {"remove": {"path": quote(removed_key), "deletionTimestamp": TIMESTAMP, "dataChange": True}},
        7: {"add": adds[BASE_FILES]},
    }
    for version, action in tail.items():
        objects[f"_delta_log/{version:020d}.json"] = (json.dumps(action) + "\n").encode()
    manifest = [{"path": k, "bytes": len(v), "sha256": sha256(v).hexdigest()}
                for k, v in sorted(objects.items())]
    for entry in inventory:
        entry.update(next(obj for obj in manifest if obj["path"] == entry["path"]))
    return objects, removed_key, {
        "manifest": manifest,
        "manifestSha256": sha256(json.dumps(manifest, separators=(",", ":")).encode()).hexdigest(),
        "data": inventory,
        "activeData": {"6": [file_key(i) for i in range(7)],
                       "7": [file_key(i) for i in (*range(7), 8)]},
        "pyarrow": pa.__version__,
    }


def case(version, phase):
    """The oracle uses arithmetic and payload generation, independent of Parquet or Delta reads."""
    assert version in (6, 7)
    select_fields = [("id", pa.int64()), ("value", pa.string_view())]
    sql = f"SELECT id, value FROM orders WHERE id IN ({SELECT_IDS[0]}, {SELECT_IDS[1]}) ORDER BY id"
    if phase == "scan":
        ids = range(7 * ROWS)
        tail = range(8 * ROWS, 9 * ROWS) if version == 7 else range(0)
        total_values = sum(map(payload_size, ids)) + sum(map(payload_size, tail))
        return (
            "SELECT count(*) AS row_total, sum(id) AS id_sum, sum(length(value)) AS value_chars FROM orders",
            [pa.field("row_total", pa.int64(), nullable=False), pa.field("id_sum", pa.int64()),
             pa.field("value_chars", pa.int64())],
            [[str(len(ids) + len(tail)), str(sum(ids) + sum(tail)), str(total_values)]],
        )
    if phase == "recovery":
        assert version == 7
        return (
            f"SELECT value FROM orders WHERE id = {SELECT_IDS[1]}",
            [pa.field(*select_fields[1])], [[payload(SELECT_IDS[1])]],
        )
    assert phase in ("selective", "approved", "denied", "before")
    return (sql, [pa.field(*field) for field in select_fields],
            [[str(j), payload(j)] for j in SELECT_IDS[:version - 5]])


def oracle():
    phases = ("selective", "scan", "approved", "denied", "recovery", "before")
    output = {"cases": [{"selection": "Version", "version": v, "logical_schema": LOGICAL}
                        for v in (6, 7)], "queries": {}}
    for phase in phases:
        sql, fields, rows = case(6 if phase == "before" else 7, phase)
        output["queries"][phase] = {
            "sql": sql, "rows": rows,
            "headers": [{"name": f.name, "type": "integer" if pa.types.is_int64(f.type) else "string"}
                        for f in fields],
        }
    return output


def verify_ipc():
    request = json.load(sys.stdin)
    version, phase = request["version"], request["phase"]
    _, fields, rows = case(version, phase)
    ipc = base64.b64decode(request["ipc"], validate=True)
    table = pa.ipc.open_stream(ipc).read_all()
    check(table, fields, rows)

    def reject(label, candidate):
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, candidate.schema) as stream:
            stream.write_table(candidate)
        try:
            check(pa.ipc.open_stream(sink.getvalue()).read_all(), fields, rows)
        except ValueError:
            return label
        raise AssertionError(f"Invalid IPC passed the oracle: {label}")

    wrong = table.column(0).to_pylist()
    wrong[0] = 0 if pa.types.is_int64(fields[0].type) else "wrong_value"
    return {
        "sha256": sha256(ipc).hexdigest(), "bytes": len(ipc), "rows": table.num_rows,
        "fields": [{"name": f.name, "type": str(f.type), "nullable": f.nullable} for f in fields],
        "rejectedControls": [
            reject("wrong_schema", table.rename_columns(["wrong_name", *table.column_names[1:]])),
            reject("wrong_value", table.set_column(0, fields[0], pa.array(wrong, type=fields[0].type))),
        ],
    }



if __name__ == "__main__":
    print(json.dumps(verify_ipc()))
