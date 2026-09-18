import unittest
import json
from pathlib import Path
import subprocess
import sys
from spill_arithmetic_oracle import expected_queries, expected_scan_queries, scaled_decimal


class ArithmeticOracleTest(unittest.TestCase):
    def test_scan_projection_selectivity_join_and_output_oracles(self):
        queries = {q['id']: q for q in expected_scan_queries(2000, 1024)}
        self.assertEqual(set(queries), {'projection', 'selective', 'no_match', 'full_scan', 'bounded_join', 'output_heavy'})
        self.assertEqual(queries['projection']['rows'][0], ['0'])
        self.assertEqual(queries['projection']['rows'][-1], ['31'])
        self.assertEqual(queries['no_match']['rows'], [])
        self.assertEqual(queries['selective']['rows'][0], ['1000', '15', '0', '91'])
        self.assertEqual(queries['bounded_join']['rows'][0], ['0', '1', '0'])
        rows = range(2000)
        self.assertEqual(queries['full_scan']['rows'], [[str(len(rows)), str(sum(r % 17 + 1 for r in rows)),
            scaled_decimal(sum(r % 1000 for r in rows), 8), str(sum(r % 7 != 0 for r in rows))]])
        self.assertEqual(len(queries['output_heavy']['rows']), 2000)
        self.assertEqual(queries['output_heavy']['rows'][1024], ['1024', 'group-0000000000000000-axon-spill-conformance', '3'])
        self.assertTrue(queries['full_scan']['schema'][1]['nullable'])
        self.assertFalse(queries['full_scan']['schema'][0]['nullable'])
        self.assertTrue(queries['selective']['schema'][-1]['nullable'])

    def test_grouped_values_nulls_and_descending_sort_positions(self):
        queries = expected_queries(4, 2)
        self.assertEqual(queries[0]["rows"], [["0", "1", "4", "0.25"], ["1", "1", "6", "0.5"]])
        self.assertEqual(queries[1]["rows"], [["0", "1", "0.125", "2", "2"], ["1", "2", "0.25", "1", "3"]])
        self.assertEqual(queries[2]["rows"], [["0", "2", "7"], ["1", "2", "3"]])

    def test_bucket_collisions_and_all_null_group(self):
        queries = expected_queries(257, 257)
        self.assertEqual(queries[0]["rows"][0], ["0", "2", "3", "32"])
        self.assertEqual(queries[1]["rows"][0], ["0", "1", "32", "54", "54"])
        self.assertEqual(queries[2]["rows"][0], ["0", "2", "258"])
        self.assertEqual(expected_queries(1, 1)[1]["rows"], [["0", "0", "0", None, None]])

    def test_exact_decimal_encoding(self):
        self.assertEqual([scaled_decimal(n, 8) for n in (0, 1, 2, 8, 257)], ["0", "0.125", "0.25", "1", "32.125"])
        self.assertEqual([scaled_decimal(n, 16) for n in (0, 1, 2, 16, 513)], ["0", "0.0625", "0.125", "1", "32.0625"])

    def test_mixed_groups_against_enumerated_sort(self):
        queries = expected_queries(300, 257)
        rows = [(row, row % 257, f"group-{row % 257:016x}-axon-spill-conformance") for row in range(300)]
        ordered = sorted(rows, key=lambda row: row[2], reverse=True)
        expected = []
        for bucket in range(256):
            positions = [position for position, row in enumerate(ordered, 1) if row[1] % 256 == bucket]
            expected.append([str(bucket), str(len(positions)), str(sum(positions))])
        self.assertEqual(queries[2]["rows"], expected)
        self.assertEqual(queries[0]["rows"][0], ["0", "2", "6", "64.125"])
        self.assertEqual(queries[1]["rows"][0], ["0", "2", "48.0625", "54", "55"])

    def test_cli_is_bound_to_declared_corpus_cells(self):
        directory = Path(__file__).parent
        corpus = json.loads((directory / "full-stack-scale-corpus.json").read_text())
        self.assertEqual({cell["id"] for cell in corpus["cells"]}, {
            "spill-8m-few", "spill-8m-many", "spill-128m-few", "spill-128m-many", "spill-1g-few", "spill-1g-many",
        })
        for cell in corpus["cells"]:
            self.assertEqual(cell["active_files"] * cell["rows_per_file"], cell["row_count"])
        result = subprocess.run([sys.executable, str(directory / "spill_arithmetic_oracle.py"), "256", "unused-output.json"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("invalid choice", result.stderr)

    def test_rejects_unsupported_geometry(self):
        for rows, groups in [(0, 1), (1, 0), (1, 2), (7, 2), (True, 1)]:
            with self.subTest(rows=rows, groups=groups), self.assertRaises(ValueError):
                expected_queries(rows, groups)


if __name__ == "__main__":
    unittest.main()
