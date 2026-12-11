# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==22.0.0"]
# ///
"""Check one Run against the pinned oracle. IPC and values stay on stdin/in memory."""

import base64
import hashlib
import json
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

REV = "8d52f15dfd303e1dec500afc5fd4d3cc29d414e2"
BASE = "apps/axon-web/tests/fixtures/canonical-checkpoint-v2-parquet-sidecar-tail/"


def fixture(path):
    return subprocess.check_output(["git", "show", REV + ":" + BASE + path])


def check(table, fields, expected_rows):
    if table.schema != pa.schema(fields):
        raise ValueError("Run IPC schema differs from the pinned fixture")
    rows = [[str(cell.as_py()) for cell in row] for row in zip(*table.columns)]
    if rows != expected_rows:
        raise ValueError("Run IPC values differ from the pinned oracle")


def main():
    case = json.load(sys.stdin)
    oracle = next(
        o
        for o in json.loads(fixture("independent-oracle.json"))["cases"]
        if o["selection"] == "Version" and o["version"] == case["version"]
    )
    manifest = json.loads(fixture("fixture-manifest.json"))
    cp = next(
        o
        for o in manifest["objects"]
        if ".checkpoint." in o["relative_path"]
        and "_sidecars/" not in o["relative_path"]
    )
    # A single in-memory checkpoint needs no dataset scanner or background I/O pool.
    with pq.ParquetFile(
        pa.BufferReader(fixture("table/" + cp["relative_path"]))
    ) as checkpoint:
        metadata = checkpoint.read(columns=["metaData"], use_threads=False)
    schema = next(
        json.loads(row["schemaString"])["fields"]
        for row in metadata["metaData"].to_pylist()
        if row
    )
    assert [[f["name"], f["type"]] for f in schema] == oracle["logical_schema"]
    assert [f["name"] for f in schema] == oracle["expected_columns"]
    projection = [1] if case["phase"] == "recovery" else [0, 1]
    logical = [schema[i] for i in projection]
    physical = {"long": pa.int64(), "string": pa.string_view()}
    fields = [
        pa.field(f["name"], physical[f["type"]], nullable=f["nullable"])
        for f in logical
    ]
    expected_rows = [
        [row[i] for i in projection]
        for row in oracle["expected_rows"]
        if int(row[0]) >= 4 and (case["phase"] != "recovery" or int(row[0]) == 5)
    ]
    ipc = base64.b64decode(case["ipc"], validate=True)
    table = pa.ipc.open_stream(ipc).read_all()
    if case["phase"] == "control":
        count = case["workRows"]
        fixture_id = int(next(row[0] for row in oracle["expected_rows"] if row[0] == "5"))
        assert table.column_names == ["row_total", "checksum"]
        assert all(pa.types.is_int64(field.type) for field in table.schema)
        assert list(zip(*[col.to_pylist() for col in table.columns])) == [
            (count, sum(range(count)) + count * fixture_id * 36),
        ]
        print(json.dumps({"sha256": hashlib.sha256(ipc).hexdigest(), "rows": table.num_rows,
                          "columns": table.column_names}))
        return
    check(table, fields, expected_rows)

    negatives = []
    if len(fields) == 2:
        for label, invalid in [
            (
                "id_as_text",
                table.set_column(0, "id", table.column(0).cast(pa.string())),
            ),
            ("renamed_id", table.rename_columns(["wrong_id", fields[1].name])),
            ("field_order", table.select([1, 0])),
            (
                "required_id",
                table.set_column(0, fields[0].with_nullable(False), table.column(0)),
            ),
        ]:
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, invalid.schema) as stream:
                stream.write_table(invalid)
            try:
                check(
                    pa.ipc.open_stream(sink.getvalue()).read_all(),
                    fields,
                    expected_rows,
                )
            except ValueError as error:
                if "schema" not in str(error):
                    raise
                negatives.append(label)
            else:
                raise AssertionError("Invalid IPC schema passed the oracle")
    print(
        json.dumps(
            {
                "sha256": hashlib.sha256(ipc).hexdigest(),
                "bytes": len(ipc),
                "rows": table.num_rows,
                "fields": [
                    {
                        "name": f.name,
                        "physical": str(f.type),
                        "logical": source["type"],
                        "nullable": f.nullable,
                    }
                    for f, source in zip(table.schema, logical, strict=True)
                ],
                "rejectedControls": negatives,
            }
        )
    )


if __name__ == "__main__":
    main()
