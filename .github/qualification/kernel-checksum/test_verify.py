"""Offline controls seeded by the exact archived package and receipt set."""
import copy
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

import verify

WORK = Path(sys.argv.pop(1)).resolve()
EVIDENCE = WORK / "evidence"
sys.path.insert(0, str(WORK / "worker/poc/roeap-browser/size"))
import check


class QualificationControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pin = verify.package(EVIDENCE, reference=True)
        cls.baseline = WORK / "baseline/new-dat"
        cls.records = verify.index(cls.baseline / "cases.jsonl")

    def compare(self, records, reference):
        with tempfile.TemporaryDirectory(dir=WORK) as temp:
            out = Path(temp) / "dat"
            shutil.copytree(self.baseline, out)
            (out / "cases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in records.values()))
            used = {r["result"].get("ipc_sha256") for r in records.values()}
            for p in out.glob("*.arrow"):
                if p.stem not in used:
                    p.unlink()
            return verify.dat(out, self.baseline, self.pin, reference, check, [])

    def test_reference_and_candidate_are_distinct(self):
        self.assertEqual(self.compare(self.records, True), {b: [22, 25] for b in verify.BROWSERS})
        with self.assertRaisesRegex(ValueError, "unexpected verdicts"):
            self.compare(self.records, False)

    def test_wrong_verdict(self):
        records = copy.deepcopy(self.records)
        records["chromium", verify.CHECKPOINT]["verdict"] = "pass"
        with self.assertRaisesRegex(ValueError, "unexpected verdicts"):
            self.compare(records, True)

    def test_missing_browser(self):
        records = {key: row for key, row in self.records.items() if key[0] != "webkit"}
        with self.assertRaisesRegex(ValueError, "missing browser"):
            self.compare(records, True)

    def test_wrong_compressed_artifact_hash(self):
        with tempfile.TemporaryDirectory(dir=WORK) as temp:
            out = Path(temp)
            shutil.copytree(EVIDENCE / "pkg", out / "pkg")
            shutil.copy(EVIDENCE / "build-package.sha256", out)
            compressed = out / "pkg/proof_bg.wasm.br"
            with compressed.open("r+b") as file:
                file.write(bytes([compressed.read_bytes()[0] ^ 1]))
            with self.assertRaisesRegex(ValueError, r"artifact hash mismatch: proof_bg.wasm.br"):
                verify.package(out, reference=True)

    def test_expected_delta_requires_open_refusal_without_io(self):
        # Synthetic validator control only. Substitute the real CRC-omitted refusals
        # while keeping the listed CRC prime and dropping the successful data traffic.
        records = copy.deepcopy(self.records)
        for (browser, case), row in records.items():
            if case in verify.CHANGES:
                row["result"] = self.records[browser, case.removesuffix("listed") + "absent"]["result"]
                row["network"] = [r for r in row["network"] if "/_delta_log/" in r["path"]]
                row["verdict"] = "pass"
        self.assertEqual(self.compare(records, False), {b: [24, 25] for b in verify.BROWSERS})
        case = next(iter(verify.CHANGES))
        key = "chromium", case
        records[key]["network"] += [
            r for r in self.records[key]["network"] if "/_delta_log/" not in r["path"]
        ]
        with self.assertRaisesRegex(ValueError, "zero data access or Arrow"):
            self.compare(records, False)


if __name__ == "__main__":
    unittest.main()
