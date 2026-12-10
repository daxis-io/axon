# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==22.0.0", "numpy==2.2.6"]
# ///
"""Write the deterministic scale corpus and its independent oracles.

Every byte derives from fixed constants: row values come from splitmix64 of the row id, all
timestamps and UUIDs are fixed, and pyarrow 22.0.0 writes every Parquet object. `--check`
regenerates into a scratch directory and compares each object's SHA-256 with fixtures.lock.json.
"""

import argparse
import copy
import hashlib
import json
import shutil
import sys
import uuid
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
OUT = ROOT / ".proof/scale/tables"
LOCK = HERE / "fixtures.lock.json"
PAGE_INDEX_FIXTURE = ROOT / "apps/axon-web/public/fixtures/prod-like/page-index-ab"
PAGE_INDEX_SHA256 = "27c03fe1530ad0de3da608192d3a7742ad0c07884e9176daec98ec098ec66a2e"
TS = 1_800_000_000_000
NS = uuid.UUID("6f0c2b55-2f7c-4c43-9f3e-5ad1b2c0a001")

EVENTS_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("bucket", pa.int32(), nullable=False),
        pa.field("value", pa.int64(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
    ]
)
DELTA_TYPES = {pa.int64(): "long", pa.int32(): "integer", pa.string(): "string"}


def log(adds, tail=1, sidecars=None, real=False):
    return {"kind": "log", "adds": adds, "tail": tail, "sidecars": sidecars, "real": real}


# Corpus. Each family varies one axis; README.md states the intent of every parameter.
TABLES = {
    # Data scale: exact-version full and selective scans over multi-row-group files.
    "scan-s": {"kind": "scan", "files": 4, "row_groups": 4, "rows_per_group": 12288},
    "scan-l": {"kind": "scan", "files": 8, "row_groups": 8, "rows_per_group": 65536},
    "pidx-hist": {"kind": "pidx"},
    # Matched log families: every add is a real 1,024-row file, sized for #148's limits.
    **{f"m-actions-{n}": log(n, tail=0, real=True) for n in (4, 16, 32, 48, 60, 64)},
    **{f"m-tail-{t}": log(4, tail=t, real=True) for t in (1, 2, 4, 8, 32, 58, 60)},
    **{f"m-adds-tail-{n}": log(n, tail=1, real=True) for n in (6, 8, 12, 16)},
    **{f"m-sidecars-{s}": log(16, tail=0, sidecars=s, real=True) for s in (0, 1, 4, 8, 16)},
    # #165 log scale: one real target file; every other add is a phantom that is never written.
    **{f"actions-{n}": log(n) for n in (4, 16, 1024, 16384, 65536)},
    **{f"sidecars-{s}": log(16384, sidecars=s) for s in (0, 1, 4, 16, 64)},
    **{f"tail-{t}": log(16, tail=t) for t in (0, 8, 48, 200, 520)},
    "history-200": {"kind": "history", "commits": 200, "interval": 20},
}
REAL_ROWS = 1024
PHANTOM_ROWS = 4096


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def fixed_uuid(*parts):
    return str(uuid.uuid5(NS, "/".join(map(str, parts))))


def splitmix64(x):
    z = x + np.uint64(0x9E3779B97F4A7C15)
    z = (z ^ (z >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    z = (z ^ (z >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return z ^ (z >> np.uint64(31))


HEX = np.frombuffer(b"0123456789abcdef", dtype=np.uint8)


def events(lo, hi):
    ids = np.arange(lo, hi, dtype=np.int64)
    mix = splitmix64(ids.astype(np.uint64))
    raw = mix.astype(">u8").view(np.uint8).reshape(-1, 8)
    text = np.empty((len(ids), 16), dtype=np.uint8)
    text[:, 0::2] = HEX[raw >> 4]
    text[:, 1::2] = HEX[raw & 0xF]
    offsets = np.arange(0, 16 * (len(ids) + 1), 16, dtype=np.int32)
    payload = pa.StringArray.from_buffers(
        len(ids), pa.py_buffer(offsets.tobytes()), pa.py_buffer(text.tobytes())
    )
    return pa.Table.from_arrays(
        [
            pa.array(ids),
            pa.array((ids % 97).astype(np.int32)),
            pa.array((mix % np.uint64(1_000_000)).astype(np.int64)),
            payload,
        ],
        schema=EVENTS_SCHEMA,
    )


def write_parquet(table, path, rows_per_group):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        table,
        path,
        row_group_size=rows_per_group,
        compression="snappy",
        use_dictionary=["bucket"],
        column_encoding={"id": "DELTA_BINARY_PACKED"},
        write_statistics=True,
        write_page_index=True,
        data_page_size=64 * 1024,
        store_schema=False,
    )


def schema_string(schema):
    return json.dumps(
        {
            "type": "struct",
            "fields": [
                {
                    "name": f.name,
                    "type": DELTA_TYPES[f.type],
                    "nullable": f.nullable,
                    "metadata": {},
                }
                for f in schema
            ],
        },
        separators=(",", ":"),
    )


def stats(table):
    minimum, maximum = {}, {}
    for name in ("id", "bucket", "value", "payload", "event_id"):
        if name in table.column_names:
            mm = pc.min_max(table[name]).as_py()
            minimum[name], maximum[name] = mm["min"], mm["max"]
    return {
        "numRecords": table.num_rows,
        "minValues": minimum,
        "maxValues": maximum,
        "nullCount": {name: 0 for name in table.column_names},
    }


def phantom_stats(index):
    lo = index * PHANTOM_ROWS
    return {
        "numRecords": PHANTOM_ROWS,
        "minValues": {"id": lo, "bucket": 0, "value": 0, "payload": "0000000000000000"},
        "maxValues": {
            "id": lo + PHANTOM_ROWS - 1,
            "bucket": 96,
            "value": 999_999,
            "payload": "ffffffffffffffff",
        },
        "nullCount": {"id": 0, "bucket": 0, "value": 0, "payload": 0},
    }


def add(path, size, file_stats):
    return {
        "add": {
            "path": path,
            "partitionValues": {},
            "size": size,
            "modificationTime": TS,
            "dataChange": True,
            "stats": json.dumps(file_stats, separators=(",", ":")),
        }
    }


def protocol(v2):
    if v2:
        return {
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["v2Checkpoint"],
                "writerFeatures": ["v2Checkpoint"],
            }
        }
    return {"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}


def metadata(name, schema):
    return {
        "metaData": {
            "id": fixed_uuid(name, "table"),
            "format": {"provider": "parquet", "options": {}},
            "schemaString": schema_string(schema),
            "partitionColumns": [],
            "configuration": {},
            "createdTime": TS,
        }
    }


def commit_info(version, operation):
    return {"commitInfo": {"timestamp": TS + version, "operation": operation}}


def write_commit(table_dir, version, actions):
    path = table_dir / f"_delta_log/{version:020}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(
        b"".join(json.dumps(a, separators=(",", ":")).encode() + b"\n" for a in actions)
    )


# Checkpoint layout mirrors the Spark checkpoints in the #148 corpus, with `stats` as JSON.
S, I64, I32, B = pa.string(), pa.int64(), pa.int32(), pa.bool_()
SMAP = pa.map_(S, S)
DV = pa.struct(
    [
        ("storageType", S),
        ("pathOrInlineDv", S),
        ("offset", I32),
        ("sizeInBytes", I32),
        ("cardinality", I64),
        ("maxRowIndex", I64),
    ]
)
ADD = pa.struct(
    [
        ("path", S),
        ("partitionValues", SMAP),
        ("size", I64),
        ("modificationTime", I64),
        ("dataChange", B),
        ("stats", S),
        ("tags", SMAP),
        ("deletionVector", DV),
        ("baseRowId", I64),
        ("defaultRowCommitVersion", I64),
        ("clusteringProvider", S),
    ]
)
REMOVE = pa.struct(
    [
        ("path", S),
        ("deletionTimestamp", I64),
        ("dataChange", B),
        ("extendedFileMetadata", B),
        ("partitionValues", SMAP),
        ("size", I64),
        ("tags", SMAP),
        ("deletionVector", DV),
        ("baseRowId", I64),
        ("defaultRowCommitVersion", I64),
        ("stats", S),
    ]
)
CHECKPOINT_FIELDS = [
    ("txn", pa.struct([("appId", S), ("version", I64), ("lastUpdated", I64)])),
    ("add", ADD),
    ("remove", REMOVE),
    (
        "metaData",
        pa.struct(
            [
                ("id", S),
                ("name", S),
                ("description", S),
                ("format", pa.struct([("provider", S), ("options", SMAP)])),
                ("schemaString", S),
                ("partitionColumns", pa.list_(S)),
                ("configuration", SMAP),
                ("createdTime", I64),
            ]
        ),
    ),
    (
        "protocol",
        pa.struct(
            [
                ("minReaderVersion", I32),
                ("minWriterVersion", I32),
                ("readerFeatures", pa.list_(S)),
                ("writerFeatures", pa.list_(S)),
            ]
        ),
    ),
    ("domainMetadata", pa.struct([("domain", S), ("configuration", S), ("removed", B)])),
]
V2_FIELDS = [
    ("checkpointMetadata", pa.struct([("version", I64), ("tags", SMAP)])),
    (
        "sidecar",
        pa.struct([("path", S), ("sizeInBytes", I64), ("modificationTime", I64), ("tags", SMAP)]),
    ),
]


def as_row(action):
    row = copy.deepcopy(action)
    for body in row.values():
        for key in ("partitionValues", "options", "configuration", "tags"):
            if isinstance(body.get(key), dict):
                body[key] = list(body[key].items())
        if isinstance(body.get("format"), dict):
            body["format"] = dict(body["format"], options=list(body["format"]["options"].items()))
    return row


def write_actions_parquet(path, actions, fields):
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist([as_row(a) for a in actions], schema=pa.schema(fields))
    pq.write_table(table, path, compression="snappy", store_schema=False)
    return path.stat().st_size


def classic_checkpoint(table_dir, version, actions):
    write_actions_parquet(
        table_dir / f"_delta_log/{version:020}.checkpoint.parquet", actions, CHECKPOINT_FIELDS
    )


def v2_checkpoint(table_dir, name, version, header, adds, sidecars):
    if sidecars == 0:
        body = adds
    else:
        body = []
        per = -(-len(adds) // sidecars)
        for i in range(sidecars):
            file_name = (
                f"{version:020}.checkpoint.{i + 1:010}.{sidecars:010}."
                f"{fixed_uuid(name, 'sidecar', i)}.parquet"
            )
            size = write_actions_parquet(
                table_dir / "_delta_log/_sidecars" / file_name,
                adds[i * per : (i + 1) * per],
                [("add", ADD), ("remove", REMOVE)],
            )
            body.append(
                {"sidecar": {"path": file_name, "sizeInBytes": size, "modificationTime": TS}}
            )
    actions = [{"checkpointMetadata": {"version": version}}, *header, *body]
    write_actions_parquet(
        table_dir / f"_delta_log/{version:020}.checkpoint.{fixed_uuid(name, 'v2')}.parquet",
        actions,
        CHECKPOINT_FIELDS + V2_FIELDS,
    )


def target_file(table_dir, index, rows=PHANTOM_ROWS):
    data = events(index * PHANTOM_ROWS, index * PHANTOM_ROWS + rows)
    path = f"data/part-{index:06}.parquet"
    write_parquet(data, table_dir / path, rows)
    return add(path, (table_dir / path).stat().st_size, stats(data))


def phantom(index):
    # Never materialized: a request for this object returns 404 and fails the case.
    return add(f"phantom/part-{index:06}.parquet", 50_000, phantom_stats(index))


def selective(lo, hi, aggregate=True):
    cols = (
        "count(*) AS n, sum(value) AS sv, min(id) AS lo, max(id) AS hi"
        if aggregate
        else "id, bucket, value, payload"
    )
    order = "" if aggregate else " ORDER BY id"
    return f"SELECT {cols} FROM fixture WHERE id >= {lo} AND id < {hi}{order}"


def build_scan(name, spec, table_dir):
    files, groups, rpg = spec["files"], spec["row_groups"], spec["rows_per_group"]
    per_file = groups * rpg
    adds = []
    for i in range(files + 1):
        path = f"data/part-{i:05}.parquet"
        data = events(i * per_file, (i + 1) * per_file)
        write_parquet(data, table_dir / path, rpg)
        adds.append(add(path, (table_dir / path).stat().st_size, stats(data)))
    header = [protocol(False), metadata(name, EVENTS_SCHEMA)]
    write_commit(table_dir, 0, [commit_info(0, "CREATE TABLE"), *header, *adds[: files - 1]])
    write_commit(table_dir, 1, [commit_info(1, "WRITE"), adds[files - 1]])
    classic_checkpoint(table_dir, 1, header + adds[:files])
    removed = adds[0]["add"]
    write_commit(
        table_dir,
        2,
        [
            commit_info(2, "DELETE"),
            {
                "remove": {
                    "path": removed["path"],
                    "deletionTimestamp": TS + 2,
                    "dataChange": True,
                    "size": removed["size"],
                }
            },
        ],
    )
    write_commit(table_dir, 3, [commit_info(3, "WRITE"), adds[files]])
    k = files // 2
    sel_lo = k * per_file + rpg + rpg // 4
    row_lo = k * per_file + 2 * rpg + 17
    full = (
        "SELECT count(*) AS n, sum(id) AS sid, sum(bucket) AS sb, sum(value) AS sv, "
        "sum(length(payload)) AS sp FROM fixture"
    )
    queries = {
        "full": {"version": 2, "sql": full},
        "sel": {"version": 2, "sql": f"{full} WHERE id >= {sel_lo} AND id < {sel_lo + 1000}"},
        "rows": {"version": 2, "sql": selective(row_lo, row_lo + 64, aggregate=False)},
    }
    return queries, "_delta_log/00000000000000000001.checkpoint.parquet", False


def build_pidx(name, table_dir):
    source = PAGE_INDEX_FIXTURE / "event-id.parquet"
    payload = source.read_bytes()
    if sha256(payload) != PAGE_INDEX_SHA256:
        raise SystemExit("historical page-index fixture changed")
    (table_dir / "data").mkdir(parents=True)
    (table_dir / "data/event-id.parquet").write_bytes(payload)
    data = pq.read_table(table_dir / "data/event-id.parquet")
    file_stats = stats(data.select(["event_id"]))
    file_stats["nullCount"] = {"event_id": 0, "payload": 0}
    header = [protocol(False), metadata(name, data.schema)]
    actions = [*header, add("data/event-id.parquet", len(payload), file_stats)]
    write_commit(table_dir, 0, [commit_info(0, "CREATE TABLE"), *actions])
    classic_checkpoint(table_dir, 0, actions)
    full = "SELECT count(*) AS n, sum(event_id) AS se, sum(length(payload)) AS sp FROM fixture"
    queries = {
        "full": {"version": 0, "sql": full},
        "sel": {"version": 0, "sql": f"{full} WHERE event_id >= 63488"},
    }
    return queries, "_delta_log/00000000000000000000.checkpoint.parquet", False


def build_log_family(name, spec, table_dir):
    n, target = spec["adds"], spec["adds"] // 2
    adds = [
        target_file(table_dir, i, REAL_ROWS)
        if spec["real"]
        else target_file(table_dir, i)
        if i == target
        else phantom(i)
        for i in range(n)
    ]
    v2 = spec["sidecars"] is not None
    header = [protocol(v2), metadata(name, EVENTS_SCHEMA)]
    if v2:
        v2_checkpoint(table_dir, name, 1, header, adds, spec["sidecars"])
        checkpoint = f"_delta_log/00000000000000000001.checkpoint.{fixed_uuid(name, 'v2')}.parquet"
    else:
        classic_checkpoint(table_dir, 1, header + adds)
        checkpoint = "_delta_log/00000000000000000001.checkpoint.parquet"
    for v in range(2, 2 + spec["tail"]):
        write_commit(
            table_dir,
            v,
            [
                commit_info(v, "STREAMING UPDATE"),
                {"txn": {"appId": "scale-tail", "version": v, "lastUpdated": TS + v}},
            ],
        )
    lo = target * PHANTOM_ROWS
    queries = {"sel": {"version": 1 + spec["tail"], "sql": selective(lo + 100, lo + 1100)}}
    return queries, checkpoint, v2


def build_history(name, spec, table_dir):
    commits, interval = spec["commits"], spec["interval"]
    header = [protocol(False), metadata(name, EVENTS_SCHEMA)]
    live = [target_file(table_dir, 0)]
    write_commit(table_dir, 0, [commit_info(0, "CREATE TABLE"), *header, live[0]])
    for v in range(1, commits):
        live.append(phantom(v))
        write_commit(table_dir, v, [commit_info(v, "WRITE"), live[-1]])
        if v % interval == 0:
            classic_checkpoint(table_dir, v, header + live)
    queries = {"sel": {"version": 105, "sql": selective(100, 1100)}}
    return queries, "_delta_log/00000000000000000100.checkpoint.parquet", False


def classify(relative_path):
    if not relative_path.startswith("_delta_log/"):
        return "data"
    if relative_path.startswith("_delta_log/_sidecars/"):
        return "sidecar"
    if ".checkpoint." in relative_path:
        return "checkpoint"
    return "commit"


# ---- Independent oracle: replay the written log with pyarrow and scan written Parquet. ----


def replay(table_dir, version):
    """Return {path: stats} for the files live at `version`, read back from disk."""
    log = table_dir / "_delta_log"
    checkpoints = sorted(
        int(p.name[:20]) for p in log.glob("*.checkpoint*.parquet") if int(p.name[:20]) <= version
    )
    live, start = {}, 0
    if checkpoints:
        start = checkpoints[-1] + 1
        parts = list(log.glob(f"{checkpoints[-1]:020}.checkpoint*.parquet"))
        assert len(parts) == 1, parts
        rows = pq.read_table(parts[0]).to_pylist()
        for row in rows:
            if row.get("sidecar"):
                rows += pq.read_table(log / "_sidecars" / row["sidecar"]["path"]).to_pylist()
        for row in rows:
            if row.get("add"):
                live[row["add"]["path"]] = json.loads(row["add"]["stats"])
    for v in range(start, version + 1):
        for line in (log / f"{v:020}.json").read_text().splitlines():
            action = json.loads(line)
            if "add" in action:
                live[action["add"]["path"]] = json.loads(action["add"]["stats"])
            if "remove" in action:
                live.pop(action["remove"]["path"])
    return live


def bounds(sql):
    if " WHERE " not in sql:
        return None
    where = sql.split(" WHERE ", 1)[1].split(" ORDER BY ")[0]
    column = where.split()[0]
    lo = int(where.split(">= ")[1].split()[0])
    hi = int(where.split("< ")[1].split()[0]) if " < " in where else None
    return column, lo, hi


def expected(table_dir, query):
    """Evaluate the query with pyarrow over the files live at the selected version."""
    live = replay(table_dir, query["version"])
    sql = query["sql"]
    predicate = bounds(sql)
    real, pruned = [], []
    for path, file_stats in sorted(live.items()):
        if (table_dir / path).exists():
            real.append(path)
            continue
        # A phantom must be excluded by its own Delta stats, or the table is unreadable.
        column, lo, hi = predicate
        assert file_stats["maxValues"][column] < lo or (
            hi is not None and file_stats["minValues"][column] >= hi
        ), path
        pruned.append(path)
    data = pa.concat_tables(pq.read_table(table_dir / p) for p in real)
    if predicate:
        column, lo, hi = predicate
        mask = pc.greater_equal(data[column], lo)
        if hi is not None:
            mask = pc.and_(mask, pc.less(data[column], hi))
        data = data.filter(mask)
    select = sql.split("SELECT ", 1)[1].split(" FROM ")[0]
    if "count(*)" not in select:
        data = data.sort_by("id")
        columns = [c.strip() for c in select.split(",")]
        return columns, [list(r.values()) for r in data.select(columns).to_pylist()], real, pruned
    columns, row = [], []
    for item in select.split(", "):
        expr, alias = item.rsplit(" AS ", 1)
        columns.append(alias)
        if expr == "count(*)":
            row.append(data.num_rows)
            continue
        fn, arg = expr[:-1].split("(", 1)
        if arg.startswith("length("):
            values = pc.utf8_length(data[arg[7:-1]])
        else:
            values = data[arg]
        row.append(getattr(pc, fn)(values).as_py())
    return columns, [row], real, pruned


def build(name, spec, out):
    table_dir = out / name / "table"
    table_dir.mkdir(parents=True)
    kind = spec["kind"]
    if kind == "scan":
        queries, checkpoint, v2 = build_scan(name, spec, table_dir)
    elif kind == "pidx":
        queries, checkpoint, v2 = build_pidx(name, table_dir)
    elif kind == "history":
        queries, checkpoint, v2 = build_history(name, spec, table_dir)
    else:
        queries, checkpoint, v2 = build_log_family(name, spec, table_dir)
    checkpoint_version = int(checkpoint.split("/")[-1][:20])
    objects = []
    for path in sorted(p for p in table_dir.rglob("*") if p.is_file()):
        rel = path.relative_to(table_dir).as_posix()
        if (
            kind != "history"
            and classify(rel) == "commit"
            and int(rel[11:31]) <= checkpoint_version
        ):
            # Pre-checkpoint commits are cleaned up, as in the #148 corpus manifests.
            path.unlink()
            continue
        payload = path.read_bytes()
        objects.append(
            {
                "relative_path": rel,
                "size_bytes": len(payload),
                "sha256": sha256(payload),
                "class": classify(rel),
            }
        )
    for query in queries.values():
        columns, rows, real, pruned = expected(table_dir, query)
        query.update(
            expected_columns=columns,
            expected_rows=rows,
            live_real_files=real,
            live_phantom_files=len(pruned),
        )
    if kind == "pidx":
        historical = json.loads((PAGE_INDEX_FIXTURE / "manifest.json").read_text())
        assert queries["sel"]["expected_rows"] == [
            [
                historical["expected_row_count"],
                historical["expected_event_id_sum"],
                historical["expected_payload_length_sum"],
            ]
        ]
    manifest = {
        "table": name,
        "spec": spec,
        "fixture_revision": "scale-v1",
        "checkpoint_version": checkpoint_version,
        "v2_checkpoint": v2,
        "objects": objects,
        "queries": queries,
    }
    data = json.dumps(manifest, indent=1, sort_keys=True).encode() + b"\n"
    (out / name / "fixture-manifest.json").write_bytes(data)
    totals = {}
    for o in objects:
        t = totals.setdefault(o["class"], [0, 0])
        t[0] += 1
        t[1] += o["size_bytes"]
    return {
        "manifest_sha256": sha256(data),
        "objects": len(objects),
        "bytes": sum(o["size_bytes"] for o in objects),
        "by_class": totals,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=OUT)
    parser.add_argument("--only", nargs="+", choices=sorted(TABLES))
    parser.add_argument("--check", action="store_true", help="compare with fixtures.lock.json")
    parser.add_argument("--write-lock", action="store_true")
    args = parser.parse_args()
    names = args.only or list(TABLES)
    if args.out.exists():
        for name in names:
            shutil.rmtree(args.out / name, ignore_errors=True)
    args.out.mkdir(parents=True, exist_ok=True)
    summary = {}
    for name in names:
        summary[name] = build(name, TABLES[name], args.out)
        print(name, json.dumps(summary[name]), flush=True)
    if args.write_lock:
        tables = json.loads(LOCK.read_text())["tables"] if args.only and LOCK.exists() else {}
        lock = {"pyarrow": pa.__version__, "numpy": np.__version__, "tables": tables | summary}
        LOCK.write_text(json.dumps(lock, indent=1, sort_keys=True) + "\n")
    if args.check:
        pinned = json.loads(LOCK.read_text())
        drift = [n for n in names if pinned["tables"].get(n) != summary[n]]
        if drift:
            print("fixture drift:", drift, file=sys.stderr)
            return 1
        print(f"{len(names)} tables match fixtures.lock.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
