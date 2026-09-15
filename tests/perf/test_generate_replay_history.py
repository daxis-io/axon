import unittest
import hashlib
import json
from pathlib import Path
import tempfile
from generate_replay_history import commit_actions, snapshot_totals, generate


class ReplayHistoryTest(unittest.TestCase):
    def test_exact_commit_count_active_selection_and_retained_tombstones(self):
        base = [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}, {"add": {"path": "base.parquet", "size": 99}}]
        files = [{"path": f"history-{version:04}.parquet", "size_bytes": version + 1} for version in range(1023)]
        active = set()
        removed = set()
        for version in range(1024):
            actions = commit_actions(version, base, files)
            if version in (1, 256, 512, 768, 1022):
                self.assertEqual(actions[0]["remove"]["path"], f"history-{version - 1:04}.parquet")
                self.assertEqual(actions[1]["add"]["path"], f"history-{version:04}.parquet")
            for action in actions:
                if "add" in action:
                    active.add(action["add"]["path"])
                if "remove" in action:
                    path = action["remove"]["path"]
                    self.assertIn(path, active)
                    active.remove(path)
                    self.assertNotIn(path, removed)
                    removed.add(path)
            self.assertEqual(active, {"base.parquet"} | ({files[version]["path"]} if version < 1023 else set()))
        self.assertEqual(removed, {entry["path"] for entry in files})
        self.assertEqual(len(removed), 1023)

    def test_scalar_oracle_against_enumerated_rows(self):
        for version in (0, 1, 256, 511, 1022, 1023):
            rows = list(range(300)) + ([version % 256] if version < 1023 else [])
            expected = [str(len(rows)), str(sum(rows)), str(sum(row % 17 + 1 for row in rows)), str(sum(row % 1000 for row in rows) / 8).removesuffix(".0"), str(sum(row % 7 != 0 for row in rows))]
            self.assertEqual(snapshot_totals(300, version), expected)

    def test_materialization_preserves_sources_and_rejects_corruption(self):
        root = Path(tempfile.mkdtemp(prefix="axon-replay-history-test-"))
        schema = '{"type":"struct","fields":[]}'
        def fixture(name, files, rows, groups):
            directory = root / name
            log = directory / "table/_delta_log"
            log.mkdir(parents=True)
            actions = [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}},
                       {"metaData": {"id": "fixed", "name": "spill_conformance", "schemaString": schema}}]
            objects = []
            for index in range(files):
                relative = f"part-{index:05}.snappy.parquet"
                # Opaque byte copies exercise the postprocessor, not Parquet decoding.
                data = str(index).encode()
                (directory / "table" / relative).write_bytes(data)
                objects.append(dict(relative_path=relative, size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest()))
                actions.append({"add": {"path": relative, "size": len(data)}})
            data = "\n".join(json.dumps(action) for action in actions).encode()
            relative = "_delta_log/00000000000000000000.json"
            (directory / "table" / relative).write_bytes(data)
            objects.append(dict(relative_path=relative, size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest()))
            manifest = dict(schema_version=1, fixture_revision="browser-external-memory-v1", table_name="spill_conformance",
                            active_file_count=files, rows_per_file=rows, row_count=files*rows, group_count=groups, objects=objects)
            (directory / "fixture-manifest.json").write_text(json.dumps(manifest))
            return directory
        base = fixture("base", 4, 23532, 65536)
        bank = fixture("bank", 256, 1, 256)
        first = generate(base, bank, root / "first")
        second = generate(base, bank, root / "second")
        self.assertEqual(first, second)
        self.assertEqual(first["table_id"], "fixed")
        self.assertEqual(len(first["objects"]), 2051)
        self.assertEqual(len(list((root / "first/table").glob("history-*.parquet"))), 1023)
        self.assertEqual(len(list((root / "first/table/_delta_log").glob("*.json"))), 1024)
        self.assertEqual((root / "first/table/history-0256.parquet").read_bytes(), b"0")
        with self.assertRaises(FileExistsError):
            generate(base, bank, root / "first")
        (bank / "table/part-00000.snappy.parquet").write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "hash or size"):
            generate(base, bank, root / "corrupt")
        self.assertFalse((root / "corrupt").exists())

    def test_rejects_out_of_range_versions(self):
        for version in (-1, 1024, True):
            with self.assertRaises(ValueError):
                commit_actions(version, [], [])


if __name__ == "__main__":
    unittest.main()
