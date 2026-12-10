"""Audit the committed observations, or point SCAN_EVIDENCE at another reduced run."""

import copy
import gzip
import hashlib
import json
import os
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
EVIDENCE = Path(os.environ.get("SCAN_EVIDENCE", HERE / "evidence"))
INPUT = json.loads((EVIDENCE / "inputs.json").read_text())


def read_cases(directory):
    return [json.loads(line) for line in (directory / "cases.jsonl").read_text().splitlines()]


CASES = read_cases(EVIDENCE)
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
            with self.subTest(browser=c["browser"], case=c["case"]):
                self.assertEqual(c["opened"], {"name": "fixture", "request_id": "open"})
                self.assertEqual(c["coordinators"], 1)
                self.assertFalse(c["pageErrors"])
                self.assertFalse(any("fallback" in e for e in c["signals"]))
                self.assert_execution(c)
                for a in c["loaded"]:
                    self.assertEqual(a["sha256"], INPUT["assets"][a["asset"]]["sha256"])

    def assert_execution(self, c):
        key = c["case"]
        cancelled = key.startswith("cancel-")
        footer = key.startswith("cancel-footer")
        lost = cancelled and "error" in c["followup"]
        if key == "cancel-footer-watchdog":
            self.assertTrue(lost)
        if lost:
            self.assertTrue(footer)
        self.assertEqual("retry" in c, lost)
        failures = ["parked GET still connected four seconds after cancellation"] if footer else []
        if lost:
            failures += [
                "same-table follow-up returned no IPC",
                "unexpected instantiation",
                "worker reload or restart",
            ]
        self.assertCountEqual(c["failures"], failures)
        generations = 2 if lost else 1
        self.assertCountEqual(
            [a["asset"] for a in c["loaded"]],
            ["sdk", "manifest", "coordinator"] + ["child", "wasm"] * generations,
        )
        starts = ["open", "after-invalidation"] if lost else ["open"]
        self.assertCountEqual(
            [
                (e["progress"]["context"]["request_id"], e["progress"]["stage"])
                for e in c["signals"]
                if "progress" in e
            ],
            [(request, stage) for request in starts for stage in ("started", "finished")],
        )

        expected_errors = []
        if cancelled:
            expected_errors.append(
                (
                    "query",
                    "cancellation",
                    "scan",
                    "execution_failed",
                    "experimental browser DataFusion query cancelled in the coordinator",
                )
            )
        if lost:
            expected_errors.extend(
                [
                    (
                        "followup",
                        "terminal_error",
                        "after-cancel",
                        "execution_failed",
                        "browser query session invalidated: sandbox query child did not drain 'scan' within 5000ms",
                    ),
                    (
                        "retry",
                        "terminal_error",
                        "after-invalidation",
                        "invalid_request",
                        "browser DataFusion session does not have an open table named 'fixture'",
                    ),
                ]
            )
        expected_signals = []
        for command, signal, request, code, message in expected_errors:
            detail = {"code": code, "message": message, "target": "browser_wasm"}
            # The public error omits fallback_reason; the worker event serializes null.
            self.assertEqual(
                c[command],
                {
                    "error": {
                        "name": "AxonWorkerError",
                        "requestId": request,
                        "message": message,
                        "queryError": detail,
                    }
                },
            )
            expected_signals.append(
                {
                    signal: {
                        "context": {
                            "phase": "query",
                            "request_id": request,
                            "query_id": request,
                            "table_name": "fixture",
                        },
                        "error": {**detail, "fallback_reason": None, "resource_details": None},
                    }
                }
            )
        self.assertEqual([e for e in c["signals"] if "progress" not in e], expected_signals)

        if not lost:
            result = c["followup"] if cancelled else c["query"]
            query = "sel" if cancelled else key
            self.assertEqual(result["request_id"], "after-cancel" if cancelled else "scan")
            self.assertEqual(result["executed_on"], "browser_wasm")
            self.assertIsNone(result["fallbackReason"])
            self.assertTrue(result["rowLimit"]["complete"])
            self.assertEqual(result["ipc"]["rows"], INPUT["queries"][query]["expected_rows"])
            self.assertEqual(
                result["ipc"]["sha256"], INPUT["candidate_groups"][query]["ipc_sha256"]
            )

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
                self.assertEqual(c["cancelledIpcChunks"], 0)
                self.assertEqual(c["peerClosedWithin4s"], "column" in key)
                self.assertTrue(c["released"])
                self.assertEqual(c["peerClosedBeforeRelease"], key != "cancel-footer")
                if "column" in key:
                    self.assertTrue(held["peerClosed"])
                    self.assertEqual(held["bytes"], int(body))
                if "watchdog" in key:
                    self.assertLess(times["held-peer-closed"], times["barrier-released"])

    def test_rejects_forged_footer_receipts(self):
        for case in read_cases(HERE / "evidence"):
            if not case["case"].startswith("cancel-footer"):
                continue
            self.assert_execution(case)
            event_index = next(i for i, e in enumerate(case["signals"]) if "cancellation" in e)
            event = case["signals"][event_index]["cancellation"]
            mutations = [
                (("failures",), case["failures"] + ["unrelated failure"]),
                (("failures",), case["failures"][1:]),
                (("query", "error", "name"), "TypeError"),
                (("query", "error", "queryError", "code"), "internal"),
                (("query", "error", "queryError", "target"), "server"),
                (("query", "error", "queryError", "fallback_reason"), "remote"),
                (("signals",), [e for e in case["signals"] if "cancellation" not in e]),
                (("signals", event_index, "cancellation", "context", "request_id"), "other"),
                (
                    ("signals", event_index, "cancellation", "error"),
                    {**event["error"], "fallback_reason": "remote"},
                ),
            ]
            for role in ("coordinator", "child", "wasm"):
                asset = next(a for a in case["loaded"] if a["asset"] == role)
                assets = case["loaded"].copy()
                assets.remove(asset)
                mutations.extend([(("loaded",), assets), (("loaded",), case["loaded"] + [asset])])
            if "ipc" in case["followup"]:
                mutations.extend(
                    [
                        (("followup", "executed_on"), "server"),
                        (("followup", "fallbackReason"), "remote"),
                    ]
                )
            else:
                mutations.append((("retry", "error", "queryError", "target"), "server"))
            for path, value in mutations:
                with self.subTest(browser=case["browser"], case=case["case"], field=path):
                    forged = copy.deepcopy(case)
                    parent = forged
                    for part in path[:-1]:
                        parent = parent[part]
                    parent[path[-1]] = value
                    with self.assertRaises(AssertionError):
                        self.assert_execution(forged)
