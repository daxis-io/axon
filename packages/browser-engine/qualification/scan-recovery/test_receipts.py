"""Audit the committed observations, or point SCAN_EVIDENCE at another reduced run."""

import gzip
import hashlib
import json
import os
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
EVIDENCE = Path(os.environ.get("SCAN_EVIDENCE", HERE / "evidence"))
INPUT = json.loads((EVIDENCE / "inputs.json").read_text())
CASES = [json.loads(line) for line in (EVIDENCE / "cases.jsonl").read_text().splitlines()]
with gzip.open(EVIDENCE / "requests.jsonl.gz", "rt") as stream:
    REQUESTS = [json.loads(line) for line in stream]


def traffic(case):
    name = case["browser"] + "-" + case["case"]
    return [r for r in REQUESTS if r["trial"] == name]


class ReceiptTests(unittest.TestCase):
    def test_matrix_and_loaded_install(self):
        browsers = ("chromium", "firefox", "webkit")
        cases = (
            "sel",
            "full",
            "cancel-column",
            "cancel-column-body",
            "cancel-footer",
            "cancel-footer-watchdog",
        )
        self.assertCountEqual(
            [(c["browser"], c["case"]) for c in CASES], [(b, k) for b in browsers for k in cases]
        )
        for source in ("run.py", "client.js"):
            key = "runner_sha256" if source == "run.py" else "client_sha256"
            self.assertEqual(hashlib.sha256((HERE / source).read_bytes()).hexdigest(), INPUT[key])
        for c in CASES:
            self.assertEqual(c["opened"], {"name": "fixture", "request_id": "open"})
            self.assertEqual(c["coordinators"], 1)
            self.assertFalse(c["pageErrors"])
            self.assertFalse(any("fallback" in e for e in c["signals"]))
            roles = {a["asset"] for a in c["loaded"]}
            self.assertEqual(roles, {"sdk", "manifest", "coordinator", "child", "wasm"})
            for a in c["loaded"]:
                self.assertEqual(a["sha256"], INPUT["assets"][a["asset"]]["sha256"])

    def test_exact_version_and_matched_cold_scans(self):
        live = set(INPUT["queries"]["full"]["live_real_files"])
        self.assertEqual(live, {f"data/part-{i:05}.parquet" for i in range(1, 8)})
        for c in CASES:
            reads = traffic(c)
            self.assertTrue(all(r["path"] in live and r["phase"] != "open" for r in reads))
            key = c["case"]
            if key not in ("sel", "full"):
                continue
            with self.subTest(browser=c["browser"], query=key):
                self.assertEqual(c["failures"], [])
                self.assertEqual({r["path"] for r in reads}, live)
                self.assertEqual(
                    (len(reads), sum(r["bytes"] for r in reads)),
                    {"sel": (43, 10093371), "full": (245, 80564550)}[key],
                )
                for r in reads:
                    start, end = map(int, r["range"][6:].split("-"))
                    self.assertEqual(
                        (r["method"], r["phase"], r["status"], r["bytes"]),
                        ("GET", "query", 206, end - start + 1),
                    )
                ipc = c["query"]["ipc"]
                self.assertEqual(ipc["rows"], INPUT["queries"][key]["expected_rows"])
                self.assertEqual(ipc["sha256"], INPUT["candidate_groups"][key]["ipc_sha256"])

    def test_cancellation_controls(self):
        for c in CASES:
            key = c["case"]
            if not key.startswith("cancel-"):
                continue
            with self.subTest(browser=c["browser"], case=key):
                [held] = [r for r in traffic(c) if r.get("held")]
                self.assertEqual(held["phase"], "query")
                body = key == "cancel-column-body"
                self.assertEqual(
                    (held["statusAtHold"], held["bytesAtHold"]), (206, 1) if body else (None, 0)
                )
                times = dict(c["timeline"])
                self.assertLessEqual(times["held"], times["cancel-called"])
                self.assertLessEqual(times["cancel-called"], times["query-settled"])
                self.assertLessEqual(times["query-settled"], times["barrier-released"])
                self.assertLessEqual(times["barrier-released"], times["followup-called"])
                self.assertLess(c["cancelMs"], 5000)
                self.assertEqual(c["query"]["error"]["requestId"], "scan")
                self.assertEqual(c["cancelledIpcChunks"], 0)
                self.assertEqual(c["peerClosedWithin4s"], "column" in key)
                child_loads = sum(a["asset"] == "child" for a in c["loaded"])
                if "column" in key:
                    self.assertEqual(c["failures"], [])
                    self.assertTrue(held["peerClosed"])
                    self.assertEqual(held["bytes"], int(body))
                else:
                    self.assertIn(
                        "parked GET still connected four seconds after cancellation", c["failures"]
                    )
                if "watchdog" in key:
                    self.assertLess(times["held-peer-closed"], times["barrier-released"])
                    self.assertIn("error", c["followup"])
                # Release at four seconds leaves a scheduling race with the five-second watchdog.
                if "error" in c["followup"]:
                    self.assertIn("did not drain", c["followup"]["error"]["message"])
                    self.assertIn("does not have an open table", c["retry"]["error"]["message"])
                    self.assertIn("same-table follow-up returned no IPC", c["failures"])
                    self.assertEqual(child_loads, 2)
                else:
                    self.assertEqual(
                        c["followup"]["ipc"]["sha256"],
                        INPUT["candidate_groups"]["sel"]["ipc_sha256"],
                    )
                    self.assertEqual(child_loads, 1)
