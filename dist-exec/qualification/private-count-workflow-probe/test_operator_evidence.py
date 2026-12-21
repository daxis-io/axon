import json
import unittest

from operator_evidence import (
    output_and_versions_match,
    record_active_version_rechecks,
    record_full_step_output,
    record_instance_preview,
)


OUTPUT = {"status": 404, "error": "not_found"}
PINS = {role: f"pinned-{role}" for role in ("workflow", "caller", "dispatch", "stand_in")}


class OperatorEvidenceTest(unittest.TestCase):
    def test_preview_shape_records_only_allowlisted_types_and_fields(self):
        receipt = {}
        record_instance_preview(receipt, {"status": "complete", "output": {
            "status": 404, "error": "not_found", "arbitrary-key": "arbitrary-value",
        }})
        self.assertEqual(receipt["instance_output_preview"], {
            "shape": {
                "wire_type": "object", "fields": {"status": "integer", "error": "string"},
                "has_extra_fields": True,
            },
            "typed_match": "contradictory",
        })

    def test_preview_classifies_exact_contradictory_and_unrecognized(self):
        cases = (
            (OUTPUT, "exact"),
            (json.dumps(OUTPUT), "exact"),
            ({"status": 200, "error": "not_found"}, "contradictory"),
            ({"status": "404", "error": "not_found"}, "contradictory"),
            ({"status": 404.0, "error": "not_found"}, "contradictory"),
            ({"status": 404, "error": "synthetic-other-error"}, "contradictory"),
            ({"status": 404, "error": None}, "contradictory"),
            ({"status": 404}, "unrecognized"),
            ({"arbitrary-key": OUTPUT}, "unrecognized"),
            ([OUTPUT], "unrecognized"),
            ('{"status":200,"status":404,"error":"not_found"}', "unrecognized"),
            ("synthetic unparseable text", "unrecognized"),
            (None, "unrecognized"),
        )
        for value, expected in cases:
            with self.subTest(value=value):
                receipt = {}
                record_instance_preview(receipt, {"status": "complete", "output": value})
                self.assertEqual(receipt["instance_output_preview"]["typed_match"], expected)
                self.assertNotIn("synthetic", json.dumps(receipt))
                self.assertNotIn("arbitrary", json.dumps(receipt))

    def test_preview_distinguishes_missing_output_from_null(self):
        for fields, wire_type in (({}, "missing"), ({"output": None}, "null")):
            with self.subTest(wire_type=wire_type):
                receipt = {}
                record_instance_preview(receipt, {"status": "complete", **fields})
                self.assertEqual(receipt["instance_output_preview"], {
                    "shape": {"wire_type": wire_type}, "typed_match": "unrecognized",
                })
        with self.assertRaises(ValueError):
            record_instance_preview({}, {"status": "running", "output": OUTPUT})

    def test_full_step_requires_an_independent_exact_typed_output(self):
        receipt = {}
        for value in (json.dumps(OUTPUT), {**OUTPUT, "status": 404.0}, {**OUTPUT, "extra": "value"}):
            with self.subTest(value=value):
                record_full_step_output(receipt, value)
                self.assertEqual(receipt["full_step_output"], {"exact_typed_match": False})
        record_full_step_output(receipt, OUTPUT)
        self.assertEqual(receipt["full_step_output"], {"exact_typed_match": True, "typed_output": OUTPUT})

    def test_unresolved_preview_cannot_pass_with_exact_step_and_versions(self):
        for preview in ({"arbitrary-key": OUTPUT}, {**OUTPUT, "status": 200}, OUTPUT):
            with self.subTest(preview=preview):
                receipt = {"instance_read": {"status": "complete"}, "trace": {"exact": True}}
                record_instance_preview(receipt, {"status": "complete", "output": preview})
                record_full_step_output(receipt, OUTPUT)
                self.assertFalse(output_and_versions_match(receipt, PINS))

                def read_version(role, deadline):
                    self.assertEqual(deadline, 12)
                    self.assertIn("instance_output_preview", receipt)
                    return PINS[role]

                record_active_version_rechecks(receipt, PINS, read_version, 12, clock=lambda: 10)
                self.assertEqual(receipt["active_version_rechecks"], {
                    role: {"status": "exact", "version_id": pin} for role, pin in PINS.items()
                })
                self.assertEqual(output_and_versions_match(receipt, PINS), preview == OUTPUT)
                self.assertFalse(output_and_versions_match(receipt, {**PINS, "caller": "different-pin"}))
                receipt["full_step_output"]["typed_output"] = {**OUTPUT, "status": 404.0}
                self.assertFalse(output_and_versions_match(receipt, PINS))
                record_full_step_output(receipt, {**OUTPUT, "status": "404"})
                self.assertFalse(output_and_versions_match(receipt, PINS))

    def test_recheck_retains_success_and_prior_read_context_after_failures(self):
        receipt = {"instance_read": {"status": "complete"}, "trace": {"exact": True}}
        record_instance_preview(receipt, {"status": "complete", "output": OUTPUT})
        record_full_step_output(receipt, OUTPUT)
        before = receipt.copy()

        def read_version(role, _deadline):
            if role == "caller":
                raise RuntimeError("synthetic private exception text")
            if role == "dispatch":
                return "synthetic unverified version"
            if role == "stand_in":
                return None
            return PINS[role]

        record_active_version_rechecks(receipt, PINS, read_version, 12, clock=lambda: 10)
        self.assertEqual(receipt["active_version_rechecks"], {
            "workflow": {"status": "exact", "version_id": PINS["workflow"]},
            "caller": {"status": "read_failed"},
            "dispatch": {"status": "version_mismatch"},
            "stand_in": {"status": "missing_version"},
        })
        self.assertEqual({key: receipt[key] for key in before}, before)
        self.assertNotIn("synthetic", json.dumps(receipt))
        self.assertFalse(output_and_versions_match(receipt, PINS))

    def test_recheck_stops_access_on_denial(self):
        receipt = {}

        def read_version(role, _deadline):
            self.assertEqual(role, "workflow")
            raise PermissionError("synthetic denied")

        record_active_version_rechecks(receipt, PINS, read_version, 12, clock=lambda: 10)
        self.assertEqual(receipt["active_version_rechecks"], {
            "workflow": {"status": "authorization_denied"},
            "caller": {"status": "not_attempted"},
            "dispatch": {"status": "not_attempted"},
            "stand_in": {"status": "not_attempted"},
        })

    def test_recheck_cannot_use_a_late_response_or_start_past_deadline(self):
        receipt = {}
        now = 10
        calls = []

        def read_version(role, deadline):
            nonlocal now
            calls.append(role)
            now = deadline
            return PINS[role]

        record_active_version_rechecks(receipt, PINS, read_version, 12, clock=lambda: now)
        self.assertEqual(calls, ["workflow"])
        self.assertEqual(receipt["active_version_rechecks"], {
            role: {"status": "deadline_elapsed"} for role in PINS
        })

    def test_recheck_distinguishes_missing_pin_and_request_timeout(self):
        receipt = {}

        def read_version(role, _deadline):
            if role == "caller":
                raise TimeoutError("synthetic timeout")
            return PINS[role]

        pins = {**PINS, "workflow": None}
        record_active_version_rechecks(receipt, pins, read_version, 12, clock=lambda: 10)
        checks = receipt["active_version_rechecks"]
        self.assertEqual(checks["workflow"], {"status": "missing_pin"})
        self.assertEqual(checks["caller"], {"status": "read_timed_out"})
        self.assertEqual(checks["dispatch"]["status"], "exact")
        self.assertEqual(checks["stand_in"]["status"], "exact")


if __name__ == "__main__":
    unittest.main()
