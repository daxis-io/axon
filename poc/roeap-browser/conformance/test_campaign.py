"""Focused regressions for DAT oracle selection and rejection stages."""

import json
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from campaign import check, dat_oracle


class OracleTests(unittest.TestCase):
    def test_historical_schema_comes_from_the_selected_read(self):
        sink = pa.BufferOutputStream()
        pq.write_table(pa.table({"id": [1]}), sink)
        files = {
            "specs/example_read_v1.json": b'{"version":1,"expected":{"rowCount":1}}',
            "specs/example_snapshot.json": json.dumps(
                {
                    "version": 2,
                    "expected": {
                        "metadata": {
                            "schemaString": json.dumps(
                                {"fields": [{"name": "added", "type": "string", "nullable": True}]}
                            )
                        }
                    },
                }
            ).encode(),
            "expected/example_read_v1/expected_data/part.parquet": sink.getvalue().to_pybytes(),
        }
        oracle = dat_oracle(files, "example", "read_v1")
        self.assertEqual(oracle["logical"], [["id", "int64", True]])
        self.assertIn("example_read_v1/expected_data", oracle["logical_source"])
        files["specs/example_read_v1.json"] = b'{"version":1,"columns":["id"],"expected":{"rowCount":1}}'
        with self.assertRaisesRegex(ValueError, "no exact snapshot schema"):
            dat_oracle(files, "example", "read_v1")

    def test_truncation_requires_family_stage_traffic_and_zero_ipc(self):
        path = "_delta_log/00000000000000000002.json"
        manifest = [{"path": path, "size": 1}]
        traffic = [{"method": "GET", "status": 200, "path": "/t/" + path}]
        spec = {"reject": "truncated_history"}
        result = {
            "call": "facade_query",
            "error": "Error: open: [DELTA_TRUNCATED_TRANSACTION_LOG]",
            "chunks": [],
        }
        check(result, spec, traffic, manifest, "/t/")
        diagnostic = "Error: open: Expected snapshot history from version 0 without a checkpoint, "
        check(
            result | {"error": diagnostic + "found first commit at version 2"},
            spec,
            traffic,
            manifest,
            "/t/",
        )
        for change, wire in [
            ({"error": diagnostic + "found first commit at version 0"}, traffic),
            ({"error": "Error: open: No protocol found in delta log."}, traffic),
            ({"error": "Error: prime: [DELTA_TRUNCATED_TRANSACTION_LOG]"}, traffic),
            ({"call": "init"}, traffic),
            ({"chunks": [8]}, traffic),
            ({}, []),
            ({}, traffic + [{"method": "HEAD", "status": 200, "path": "/t/data.parquet"}]),
        ]:
            with self.subTest(change=change, wire=wire), self.assertRaises(ValueError):
                check(result | change, spec, wire, manifest, "/t/")


if __name__ == "__main__":
    unittest.main()
