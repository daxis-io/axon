import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

from operator_evidence import (
    output_and_versions_match,
    record_active_version_rechecks,
    record_full_step_output,
    record_instance_preview,
)


OUTPUT = {"status": 404, "error": "not_found"}
PINS = {role: f"pinned-{role}" for role in ("workflow", "caller", "dispatch", "stand_in")}
WORKFLOW_ID = "synthetic-workflow"
OBSERVATION_MS = 1_800_000_000_123


def envelope(result):
    return json.dumps({"success": True, "result": result}).encode()


def preview(receipt, **result):
    record_instance_preview(receipt, envelope({"status": "complete", **result}),
                            sequence=1, observed_at_utc_ms=OBSERVATION_MS)


def deployment(*versions):
    return {"id": "synthetic-deployment", "versions": [
        {"version_id": version, "percentage": percentage} for version, percentage in versions
    ]}


def version_result(role):
    if role == "workflow":
        return {"id": WORKFLOW_ID, "version_id": PINS[role]}
    return deployment((PINS[role], 100.0))


def local_reader(raw=b"", exit_code=0):
    return [sys.executable, "-c", "import sys; sys.stdout.write(sys.argv[1]); sys.exit(int(sys.argv[2]))",
            raw.decode(), str(exit_code)]


def recheck(receipt, command=None, *, pins=PINS, seconds=5):
    if command is None:
        command = lambda role, _: local_reader(envelope(version_result(role)))
    record_active_version_rechecks(receipt, pins, WORKFLOW_ID, command, time.monotonic() + seconds)
    return {role: check["status"] for role, check in receipt["active_version_rechecks"].items()}


class OperatorEvidenceTest(unittest.TestCase):
    def test_preview_classifies_without_retaining_arbitrary_values_or_keys(self):
        cases = (
            (OUTPUT, "exact"),
            (json.dumps(OUTPUT), "exact"),
            ({"status": 200, "error": "not_found"}, "contradictory"),
            ({"status": "404", "error": "not_found"}, "contradictory"),
            ({"status": 404.0, "error": "not_found"}, "contradictory"),
            ({"status": 404, "error": "synthetic-other-error"}, "contradictory"),
            ({**OUTPUT, "arbitrary-key": "synthetic-value"}, "contradictory"),
            ({"status": 404}, "unrecognized"),
            ({"arbitrary-key": OUTPUT}, "unrecognized"),
            ([OUTPUT], "unrecognized"),
            (None, "unrecognized"),
        )
        for value, expected in cases:
            with self.subTest(value=value):
                receipt = {}
                preview(receipt, output=value)
                self.assertEqual(receipt["instance_output_preview"]["typed_match"], expected)
                self.assertNotIn("synthetic", json.dumps(receipt))
                self.assertNotIn("arbitrary", json.dumps(receipt))
        receipt = {}
        preview(receipt, output={**OUTPUT, "arbitrary-key": "synthetic-value"})
        self.assertEqual(receipt["instance_output_preview"]["shape"], {
            "wire_type": "object", "fields": {"status": "integer", "error": "string"},
            "has_extra_fields": True,
        })

    def test_rejects_malformed_and_duplicate_raw_instance_responses(self):
        cases = (
            b'{"success":true,',
            b'{"success":true,"result":{"status":"complete","output":"\xff"}}',
            b'{"success":true,"result":{"status":"complete","output":NaN}}',
            b'{"success":false,"success":true,"result":{"status":"complete"}}',
            b'{"success":true,"result":{"status":"running","status":"complete"}}',
            br'{"success":true,"result":{"status":"complete","output":{"status":200,"\u0073tatus":404,"error":"not_found"}}}',
            b'{"success":true,"result":{"status":"complete","output":null,"output":{"status":404,"error":"not_found"}}}',
        )
        for raw in cases:
            with self.subTest(raw=raw):
                receipt = {}
                record_instance_preview(receipt, raw, sequence=1, observed_at_utc_ms=OBSERVATION_MS)
                self.assertEqual(receipt["instance_output_preview"]["typed_match"], "unrecognized")
                self.assertEqual(receipt["instance_output_preview"]["shape"], {"response": "invalid"})
        last_wins = json.loads(cases[-1])
        self.assertEqual(last_wins["result"]["output"], OUTPUT)
        with self.assertRaises(TypeError):
            record_instance_preview({}, last_wins, sequence=1, observed_at_utc_ms=OBSERVATION_MS)

    def test_rejects_malformed_and_duplicate_encoded_preview(self):
        for value in ('{"status":404,', '{"status":404,"error":NaN}',
                      '{"status":200,"status":404,"error":"not_found"}'):
            with self.subTest(value=value):
                receipt = {}
                preview(receipt, output=value)
                self.assertEqual(receipt["instance_output_preview"]["typed_match"], "unrecognized")
                self.assertEqual(receipt["instance_output_preview"]["shape"], {
                    "wire_type": "string", "decoded_type": "invalid_json",
                })

    def test_preserves_first_selected_preview_with_bounded_read_metadata(self):
        receipt = {}
        raw = envelope({"status": "complete", "output": OUTPUT})
        for sequence, time_ms in ((0, OBSERVATION_MS), (True, OBSERVATION_MS), (2**31, OBSERVATION_MS),
                                  (1, -1), (1, 253_402_300_800_000), (1, "synthetic timestamp")):
            with self.subTest(sequence=sequence, time_ms=time_ms), self.assertRaises(ValueError):
                record_instance_preview(receipt, raw, sequence=sequence, observed_at_utc_ms=time_ms)
        self.assertNotIn("instance_output_preview", receipt)
        with self.assertRaises(ValueError):
            record_instance_preview(receipt, envelope({"status": "running"}),
                                    sequence=1, observed_at_utc_ms=OBSERVATION_MS)
        for first in (envelope({"status": "complete", "output": None}), b"{"):
            with self.subTest(first=first):
                receipt = {}
                record_instance_preview(receipt, first, sequence=3, observed_at_utc_ms=OBSERVATION_MS)
                selected = receipt["instance_output_preview"]
                record_instance_preview(receipt, raw, sequence=4, observed_at_utc_ms=OBSERVATION_MS + 123)
                self.assertIs(receipt["instance_output_preview"], selected)
                self.assertEqual(selected["typed_match"], "unrecognized")
                self.assertEqual(selected["read"], {
                    "label": "completed_instance_get", "sequence": 3, "observed_at_utc_ms": OBSERVATION_MS,
                })

    def test_preview_distinguishes_missing_output_from_null(self):
        for fields, wire_type in (({}, "missing"), ({"output": None}, "null")):
            with self.subTest(wire_type=wire_type):
                receipt = {}
                preview(receipt, **fields)
                self.assertEqual(receipt["instance_output_preview"]["shape"], {"wire_type": wire_type})
                self.assertEqual(receipt["instance_output_preview"]["typed_match"], "unrecognized")

    def test_full_step_requires_an_independent_exact_typed_output(self):
        receipt = {}
        for value in (json.dumps(OUTPUT), {**OUTPUT, "status": 404.0}, {**OUTPUT, "extra": "value"}):
            with self.subTest(value=value):
                record_full_step_output(receipt, value)
                self.assertEqual(receipt["full_step_output"], {"exact_typed_match": False})
        record_full_step_output(receipt, OUTPUT)
        self.assertEqual(receipt["full_step_output"], {"exact_typed_match": True, "typed_output": OUTPUT})

    def test_gate_requires_selected_exact_preview_typed_full_step_and_pinned_versions(self):
        version_receipt = {}
        self.assertEqual(recheck(version_receipt), dict.fromkeys(PINS, "exact"))
        for value in ({"arbitrary-key": OUTPUT}, {**OUTPUT, "status": 200}, OUTPUT):
            with self.subTest(value=value):
                receipt = version_receipt.copy()
                preview(receipt, output=value)
                self.assertFalse(output_and_versions_match(receipt, PINS))
                record_full_step_output(receipt, OUTPUT)
                self.assertEqual(output_and_versions_match(receipt, PINS), value == OUTPUT)
                self.assertFalse(output_and_versions_match(receipt, {**PINS, "caller": "different-pin"}))
                receipt["full_step_output"]["typed_output"] = {**OUTPUT, "status": 404.0}
                self.assertFalse(output_and_versions_match(receipt, PINS))
        record_full_step_output(version_receipt, OUTPUT)
        for read in ({}, {"label": "completed_instance_get"}):
            version_receipt["instance_output_preview"] = {"typed_match": "exact", "read": read}
            self.assertFalse(output_and_versions_match(version_receipt, PINS))

    def test_recheck_rejects_wrong_identity_split_malformed_and_mismatched_workloads(self):
        scenarios = (
            ({"workflow": {"id": "other-workflow", "version_id": PINS["workflow"]},
              "caller": deployment((PINS["caller"], 50), ("other", 50)),
              "dispatch": deployment((PINS["dispatch"], "100")),
              "stand_in": deployment(("other", 100))},
             {"workflow": "invalid_response", "caller": "invalid_response",
              "dispatch": "invalid_response", "stand_in": "version_mismatch"}),
            ({"workflow": {"id": WORKFLOW_ID, "version_id": "other-workflow-version"},
              "caller": deployment((PINS["caller"], 100), (PINS["caller"], 0)),
              "dispatch": deployment((PINS["dispatch"], 99)),
              "stand_in": {"id": "synthetic-deployment", "versions": [None]}},
             {"workflow": "version_mismatch", "caller": "invalid_response",
              "dispatch": "invalid_response", "stand_in": "invalid_response"}),
        )
        for results, expected in scenarios:
            with self.subTest(results=results):
                self.assertEqual(recheck({}, lambda role, _: local_reader(envelope(results[role]))), expected)

        def near_full_allocation(role, _timeout):
            raw = envelope(version_result(role))
            return local_reader(raw.replace(b'100.0', b'99.99999999999999999'))

        self.assertEqual(recheck({}, near_full_allocation), {
            "workflow": "exact", "caller": "invalid_response",
            "dispatch": "invalid_response", "stand_in": "invalid_response",
        })

    def test_recheck_keeps_earlier_context_and_success_when_a_read_fails(self):
        receipt = {"instance_read": {"status": "complete"}, "trace": {"exact": True}}
        preview(receipt, output=None)
        record_full_step_output(receipt, OUTPUT)
        before = receipt.copy()

        def command(role, _timeout):
            if role == "caller":
                return local_reader(b"synthetic private response text", exit_code=1)
            if role == "dispatch":
                return local_reader(b'{"success":false,"success":true}')
            return local_reader(envelope(version_result(role)))

        self.assertEqual(recheck(receipt, command), {
            "workflow": "exact", "caller": "read_failed", "dispatch": "invalid_response", "stand_in": "exact",
        })
        self.assertEqual({key: receipt[key] for key in before}, before)
        self.assertNotIn("synthetic", json.dumps(receipt))
        self.assertFalse(output_and_versions_match(receipt, PINS))

    def test_recheck_stops_access_on_denial(self):
        calls = []

        def command(role, _timeout):
            calls.append(role)
            return local_reader(exit_code=77)

        self.assertEqual(recheck({}, command), {
            "workflow": "authorization_denied", "caller": "not_attempted",
            "dispatch": "not_attempted", "stand_in": "not_attempted",
        })
        self.assertEqual(calls, ["workflow"])

    def test_recheck_skips_elapsed_deadline_and_preserves_reader_reported_timeout(self):
        self.assertEqual(recheck({}, lambda *_: self.fail("unexpected read"), seconds=0),
                         dict.fromkeys(PINS, "deadline_elapsed"))
        pins = {**PINS, "workflow": None}
        self.assertEqual(recheck({}, lambda *_: local_reader(exit_code=124), pins=pins), {
            "workflow": "missing_pin", "caller": "read_timed_out",
            "dispatch": "read_timed_out", "stand_in": "read_timed_out",
        })

    def test_recheck_kills_and_reaps_a_reader_blocked_on_io(self):
        calls = []
        with tempfile.TemporaryDirectory() as scratch:
            fifo = Path(scratch) / "hung-read"
            pid_file = Path(scratch) / "reader.pid"
            os.mkfifo(fifo)

            def command(role, timeout):
                calls.append((role, timeout))
                if role == "workflow":
                    return local_reader(envelope(version_result(role)))
                return [sys.executable, "-c", (
                    "import os, pathlib, sys\n"
                    "pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))\n"
                    "print('synthetic partial response', flush=True)\n"
                    "with open(sys.argv[2], 'rb') as stream: stream.read()\n"
                ), str(pid_file), str(fifo)]

            receipt = {}
            start = time.monotonic()
            self.assertEqual(recheck(receipt, command, seconds=1.5), {
                "workflow": "exact", "caller": "read_timed_out",
                "dispatch": "deadline_elapsed", "stand_in": "deadline_elapsed",
            })
            self.assertLess(time.monotonic() - start, 5)
            self.assertEqual([role for role, _ in calls], ["workflow", "caller"])
            self.assertTrue(0 < calls[1][1] < calls[0][1] <= 1.5)
            with self.assertRaises(ProcessLookupError):
                os.kill(int(pid_file.read_text()), 0)
            self.assertNotIn("synthetic partial response", json.dumps(receipt))


if __name__ == "__main__":
    unittest.main()
