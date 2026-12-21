# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==22.0.0"]
# ///
"""Recompute the Turntable orders oracle or check one captured editor Run."""

import base64
from collections import defaultdict
from datetime import date
import hashlib
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from check_ipc import check

TURNTABLE_FIXTURE = Path(__file__).parent / "fixtures" / "turntable-orders"
TURNTABLE_PARQUET_SHA256 = "41d79b628ad469567b33b3188d4361f25526cd5228b3799b63320b170c48ba94"


def generate_turntable_oracle():
    if pa.__version__ != "22.0.0":
        raise ValueError("Turntable oracle requires PyArrow 22.0.0")
    data = (TURNTABLE_FIXTURE / "orders-0.parquet").read_bytes()
    if len(data) != 1374 or hashlib.sha256(data).hexdigest() != TURNTABLE_PARQUET_SHA256:
        raise ValueError("Turntable Parquet differs from the pinned fixture")
    with pq.ParquetFile(pa.BufferReader(data)) as parquet:
        if parquet.metadata.num_row_groups != 1 or any(
            parquet.metadata.row_group(0).column(i).compression != "UNCOMPRESSED"
            for i in range(parquet.metadata.num_columns)
        ):
            raise ValueError("Unexpected Turntable Parquet encoding")
        orders = parquet.read(use_threads=False).to_pylist()
    first, stop = date(2026, 1, 1), date(2026, 1, 2)
    ids = ("a", "b")
    amounts = defaultdict(list)
    for row in orders:
        if row["order_id"] in ids and row["status"] == "paid" and first <= row["day"] < stop:
            amounts[row["day"]].append(row["amount_cents"])
    # The facade emits VARCHAR as Utf8View. The SUM is nullable and COUNT is required.
    return {
        "source_commit": "292a5ae73a38f06f8cc9eadfd96d6ee2e72fd672",
        "parquet_sha256": TURNTABLE_PARQUET_SHA256,
        "sql": (
            "SELECT CAST(day AS VARCHAR) AS day, CAST(SUM(amount_cents) AS BIGINT) AS total_cents, "
            "COUNT(order_id) AS order_count FROM orders "
            f"WHERE order_id IN ('{ids[0]}', '{ids[1]}') AND status = 'paid' "
            f"AND day >= DATE '{first}' AND day < DATE '{stop}' GROUP BY day"
        ),
        "fields": [
            {"name": "day", "type": "string_view", "nullable": False},
            {"name": "total_cents", "type": "int64", "nullable": True},
            {"name": "order_count", "type": "int64", "nullable": False},
        ],
        "rows": [
            [day.isoformat(), str(sum(cents)), str(len(cents))]
            for day, cents in sorted(amounts.items())
        ],
    }


def check_turntable(case):
    oracle = json.loads((TURNTABLE_FIXTURE / "independent-oracle.json").read_text())
    if generate_turntable_oracle() != oracle:
        raise ValueError("Pinned Turntable oracle differs from independent Parquet calculation")
    fields = [pa.field(**field) for field in oracle["fields"]]
    ipc = base64.b64decode(case["ipc"], validate=True)
    table = pa.ipc.open_stream(ipc).read_all()
    check(table, fields, oracle["rows"])

    negatives = rejected_schema_controls(
        fields,
        oracle["rows"],
        [
            ("field_type", table.set_column(1, fields[1].name, table.column(1).cast(pa.string()))),
            ("field_name", table.rename_columns(["wrong_day", fields[1].name, fields[2].name])),
            ("field_order", table.select([1, 0, 2])),
            (
                "field_nullability",
                table.set_column(0, fields[0].with_nullable(True), table.column(0)),
            ),
        ],
    )
    print(json.dumps({"sha256": hashlib.sha256(ipc).hexdigest(), "rejectedControls": negatives}))


def rejected_schema_controls(fields, expected_rows, controls):
    negatives = []
    for label, invalid in controls:
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, invalid.schema) as stream:
            stream.write_table(invalid)
        try:
            check(pa.ipc.open_stream(sink.getvalue()).read_all(), fields, expected_rows)
        except ValueError as error:
            if "Run IPC schema differs" not in str(error):
                raise
            negatives.append(label)
        else:
            raise AssertionError("Invalid IPC schema passed the oracle")
    return negatives


if __name__ == "__main__":
    if sys.argv[1:] == ["--generate-oracle"]:
        print(json.dumps(generate_turntable_oracle(), indent=2))
    elif not sys.argv[1:]:
        check_turntable(json.load(sys.stdin))
    else:
        raise ValueError("Unknown Turntable IPC checker arguments")
