"""Offline publication checks using synthetic private receipts."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from summarize_hosted import CASE, ENGINES, PHASES, summarize

SECRET = "private-bearer-and-request-id-canary"
PIN = "a" * 64
COMMIT = "b" * 40


def private_receipt(engine, index):
    ipc = {"sha256": str(index) * 64, "rows": 1, "bytes": 456, "private": SECRET}
    counts = {
        "requests": 2,
        "requestBodyBytes": 0,
        "responseBodyBytes": 32,
        "requestId": SECRET,
    }
    return {
        "browser": engine,
        "browserVersion": "1.2",
        "compilationTiming": "unavailable: bindgen exposes no isolated compilation interval",
        "mode": "hosted-staging-test-broker",
        "authority": "mock_broker",
        "fixtureRevision": COMMIT,
        "origin": SECRET,
        "stagingVerification": {
            "sha256": PIN,
            "stagingCommit": COMMIT,
            "deploymentId": SECRET,
        },
        "identity": {
            "sourceCommit": COMMIT,
            "manifestSha256": PIN,
            "moduleWireSha256": PIN,
            "verifiedPaths": 24,
        },
        "anonymousBrokerStatus": 401,
        "exactReads": [
            {"version": v, "gridRowsMatched": 1, "ipc": ipc} for v in (7, 6)
        ],
        "renewalApproveDeny": {
            "approvedExactRetry": True,
            "denialCase": CASE,
            "recoveryIpc": ipc,
            "denied": {"publishedRows": 0, "ipcMessages": 0},
            "deniedHistoryFailures": 1,
            "browserResponseStatuses": {"approved": {"200": index}},
        },
        "perLayerCosts": {
            phase: {
                "broker": counts,
                "storage": None,
                "cdn": None,
                "correlationSha256": SECRET,
            }
            for phase in PHASES
        },
        "reconnect": {"staleRows": 0},
        "module": {
            "workers": [{"phase": "connect", "timing": None, "url": SECRET}],
            "responses": [
                {
                    "phase": "approved",
                    "status": 200,
                    "brotli": True,
                    "cdnCache": "HIT",
                    "cookie": SECRET,
                }
            ],
        },
    }


class RedactionTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        for index, engine in enumerate(ENGINES, 1):
            (self.directory / (engine + ".json")).write_text(
                json.dumps(private_receipt(engine, index))
            )

    def test_engine_observations_and_missing_evidence(self):
        result = summarize(self.directory, COMMIT, PIN)
        self.assertNotIn(SECRET, json.dumps(result))
        for index, engine in enumerate(ENGINES, 1):
            row = result["engines"][engine]
            self.assertEqual(
                row["browser"]["ipc"]["v6Pinned"]["sha256"], str(index) * 64
            )
            self.assertEqual(
                row["browser"]["visibleRenewalHttpStatuses"],
                {"approved": {"200": index}, "denied": None},
            )
            self.assertIsNone(row["brokerCorrelated"]["layers"]["approved"]["storage"])

    def test_rejects_malformed_or_incomplete_inputs_without_echo(self):
        path = self.directory / "webkit.json"
        original = path.read_bytes()
        for mutate in (
            lambda receipt: receipt["renewalApproveDeny"]["browserResponseStatuses"][
                "approved"
            ].update({SECRET: 1}),
            lambda receipt: receipt["module"]["responses"][0].update(cdnCache=SECRET),
            lambda receipt: receipt["identity"].update(sourceCommit="e" * 40),
            lambda receipt: receipt["stagingVerification"].update(sha256="5" * 64),
        ):
            receipt = json.loads(original)
            mutate(receipt)
            path.write_text(json.dumps(receipt))
            self.assert_private_failure()
        path.write_bytes(original)
        path.rename(path.with_suffix(".partial.json"))
        self.assert_private_failure()

    def assert_private_failure(self):
        result = subprocess.run(
            [
                sys.executable,
                Path(__file__).with_name("summarize_hosted.py"),
                self.directory,
                COMMIT,
                PIN,
            ],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertEqual(
            result.stderr.strip(), "Incomplete or invalid hosted staging receipts"
        )
