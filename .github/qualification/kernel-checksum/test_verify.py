"""Offline controls seeded by the exact archived package and receipt set."""
import copy
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import fixtures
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

    def test_fixture_hash_is_checked_before_extraction(self):
        with tempfile.TemporaryDirectory(dir=WORK) as temp:
            damaged = Path(temp) / "fixtures.tar.gz"
            damaged.write_bytes(fixtures.ARCHIVE.read_bytes() + b"tampered")
            with patch.object(fixtures, "ARCHIVE", damaged):
                with self.assertRaisesRegex(ValueError, "fixture snapshot SHA-256 mismatch"):
                    fixtures.stage(Path(temp))
            self.assertFalse((Path(temp) / ".proof").exists())

    def test_receipt_replay_rejects_reference_package(self):
        with self.assertRaisesRegex(ValueError, "expected hosted candidate"):
            verify.recorded_package(EVIDENCE)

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

    def test_missing_case_with_all_browsers_present(self):
        records = self.records.copy()
        del records["webkit", "multipart_v2_checkpoint"]
        with self.assertRaisesRegex(ValueError, "case inventory changed"):
            self.compare(records, True)

    def test_missing_arrow_evidence(self):
        with tempfile.TemporaryDirectory(dir=WORK) as temp:
            out = Path(temp) / "dat"
            shutil.copytree(self.baseline, out)
            next(out.glob("*.arrow")).unlink()
            with self.assertRaisesRegex(ValueError, "Arrow artifact inventory"):
                verify.dat(out, self.baseline, self.pin, True, check, [])

    def test_unapproved_verdict_change(self):
        records = copy.deepcopy(self.records)
        records["firefox", "multipart_v2_checkpoint"]["verdict"] = "fail"
        with self.assertRaisesRegex(ValueError, "unexpected verdicts.*multipart_v2_checkpoint"):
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

    def test_oversize_with_matching_hashes(self):
        with tempfile.TemporaryDirectory(dir=WORK) as temp:
            out = Path(temp)
            shutil.copytree(EVIDENCE / "pkg", out / "pkg")
            compressed = out / "pkg/proof_bg.wasm.br"
            with compressed.open("r+b") as file:
                file.truncate(verify.BUDGET + 1)
            (out / "build-package.sha256").write_text("".join(
                f"{verify.sha(out / 'pkg' / name)}  {name}\n" for name in verify.REFERENCE
            ))
            with self.assertRaisesRegex(ValueError, "exceeds budget"):
                verify.package(out, reference=False)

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
