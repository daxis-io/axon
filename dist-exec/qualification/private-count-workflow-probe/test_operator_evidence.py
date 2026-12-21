from dataclasses import replace
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

from operator_evidence import (
    ProbeReadScope,
    output_version_subchecks_match,
    record_active_version_rechecks,
    record_full_step_output,
    record_instance_preview,
)


OUTPUT = {"status": 404, "error": "not_found"}
PINS = {role: f"pinned-{role}" for role in ("workflow", "caller", "dispatch", "stand_in")}
WORKFLOW_ID = "fixture-workflow-id"
SCOPE = ProbeReadScope(WORKFLOW_ID, "fixture-workflow", "fixture-instance", PINS["workflow"])
STEP = "private-count-transport-fixture"
STEP_ROW = {"type": "step", "name": STEP, "success": True, "attempts": [{"success": True}]}
OBSERVATION_MS = 1_800_000_000_123


def envelope(result):
    return json.dumps({"success": True, "result": result}).encode()


def instance_body(**result):
    return envelope({
        "status": "complete", "versionId": PINS["workflow"], "trigger": {"source": "api"},
        "steps": [STEP_ROW], **result,
    })


def preview(receipt, **result):
    return record_instance_preview(receipt, instance_body(**result), SCOPE, request_target=SCOPE.instance_target,
                                   sequence=1, observed_at_utc_ms=OBSERVATION_MS)


def step_body(value):
    return {"name": STEP, "type": "step", "status": "complete", "error": None, "output": value}


def step_read(receipt, raw, *, target=SCOPE.step_target(STEP), sequence=1):
    return record_full_step_output(receipt, raw, SCOPE, request_target=target, sequence=sequence,
                                   observed_at_utc_ms=OBSERVATION_MS + sequence)


def full_step(receipt, value, *, sequence=1):
    return step_read(receipt, envelope(step_body(value)), sequence=sequence)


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
            ({"status": 404, "error": None}, "contradictory"),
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
        valid = instance_body(output=OUTPUT)
        duplicate = valid.replace(b'"status": 404', b'"status": 200, "status": 404')
        for raw in (*cases, duplicate):
            with self.subTest(raw=raw):
                receipt = {}
                self.assertFalse(record_instance_preview(receipt, raw, SCOPE, request_target=SCOPE.instance_target,
                                                         sequence=1, observed_at_utc_ms=OBSERVATION_MS))
                self.assertNotIn("instance_output_preview", receipt)
                self.assertEqual(receipt["unselected_instance_poll"]["status"], "invalid_response")
                self.assertTrue(record_instance_preview(receipt, valid, SCOPE, request_target=SCOPE.instance_target,
                                                        sequence=2, observed_at_utc_ms=OBSERVATION_MS + 1))
                self.assertEqual(receipt["instance_output_preview"]["typed_match"], "exact")
                self.assertEqual(receipt["instance_output_preview"]["read"]["sequence"], 2)
        last_wins = json.loads(duplicate)
        self.assertEqual(last_wins["result"]["output"], OUTPUT)
        with self.assertRaises(TypeError):
            record_instance_preview({}, last_wins, SCOPE, request_target=SCOPE.instance_target,
                                    sequence=1, observed_at_utc_ms=OBSERVATION_MS)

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
        raw = instance_body(output=OUTPUT)
        for sequence, time_ms in ((0, OBSERVATION_MS), (True, OBSERVATION_MS), (2**31, OBSERVATION_MS),
                                  (1, -1), (1, 253_402_300_800_000), (1, "synthetic timestamp")):
            with self.subTest(sequence=sequence, time_ms=time_ms), self.assertRaises(ValueError):
                record_instance_preview(receipt, raw, SCOPE, request_target=SCOPE.instance_target,
                                        sequence=sequence, observed_at_utc_ms=time_ms)
        self.assertNotIn("instance_output_preview", receipt)
        for output, typed_match in ((None, "unrecognized"), ({**OUTPUT, "status": 200}, "contradictory")):
            with self.subTest(output=output):
                receipt = {}
                self.assertTrue(record_instance_preview(receipt, instance_body(output=output), SCOPE,
                                                        request_target=SCOPE.instance_target,
                                                        sequence=3, observed_at_utc_ms=OBSERVATION_MS))
                selected = receipt["instance_output_preview"]
                self.assertFalse(record_instance_preview(receipt, raw, SCOPE, request_target=SCOPE.instance_target,
                                                         sequence=4, observed_at_utc_ms=OBSERVATION_MS + 123))
                self.assertIs(receipt["instance_output_preview"], selected)
                self.assertEqual(selected["typed_match"], typed_match)
                self.assertEqual(selected["read"], {
                    "label": "completed_instance_get", "sequence": 3, "observed_at_utc_ms": OBSERVATION_MS,
                    "request_target": SCOPE.instance_target,
                })

    def test_only_owned_complete_polls_with_the_expected_step_are_selected(self):
        cases = (
            (SCOPE.step_target(STEP), {"output": OUTPUT}, "wrong_target"),
            (SCOPE.instance_target, {"status": "running", "output": OUTPUT}, "not_complete"),
            (SCOPE.instance_target, {}, "incomplete_response"),
            (SCOPE.instance_target, {"output": OUTPUT, "versionId": "other-version"}, "identity_mismatch"),
            (SCOPE.instance_target, {"output": OUTPUT, "trigger": {"source": "binding"}}, "identity_mismatch"),
            (SCOPE.instance_target, {"output": OUTPUT, "steps": []}, "unidentified_step"),
            (SCOPE.instance_target, {"output": OUTPUT, "steps": [STEP_ROW, STEP_ROW]}, "unidentified_step"),
            (SCOPE.instance_target, {"output": OUTPUT, "steps": [{**STEP_ROW, "attempts": []}]}, "unidentified_step"),
        )
        for target, fields, status in cases:
            with self.subTest(status=status, fields=fields):
                receipt = {}
                self.assertFalse(record_instance_preview(receipt, instance_body(**fields), SCOPE,
                                                         request_target=target, sequence=1,
                                                         observed_at_utc_ms=OBSERVATION_MS))
                self.assertNotIn("instance_output_preview", receipt)
                self.assertEqual(receipt["unselected_instance_poll"]["status"], status)
                self.assertTrue(record_instance_preview(receipt, instance_body(output=None), SCOPE,
                                                        request_target=SCOPE.instance_target, sequence=2,
                                                        observed_at_utc_ms=OBSERVATION_MS + 1))
                self.assertEqual(receipt["instance_output_preview"]["shape"], {"wire_type": "null"})

    def test_full_step_requires_an_independent_exact_typed_output(self):
        for value in ({**OUTPUT, "status": 404.0}, {**OUTPUT, "extra": "value"}, {**OUTPUT, "error": None}):
            with self.subTest(value=value):
                receipt = {}
                preview(receipt, output=OUTPUT)
                self.assertTrue(full_step(receipt, value))
                self.assertEqual(receipt["full_step_output"]["status"], "output_mismatch")
                self.assertNotIn("typed_output", receipt["full_step_output"])
        for raw, expected_shape in ((envelope(step_body(OUTPUT)), "result_envelope"),
                                    (json.dumps(step_body(json.dumps(OUTPUT))).encode(), "top_level")):
            with self.subTest(expected_shape=expected_shape):
                receipt = {}
                preview(receipt, output=OUTPUT)
                self.assertTrue(step_read(receipt, raw))
                self.assertEqual(receipt["full_step_output"], {
                    "status": "exact", "typed_output": OUTPUT, "endpoint_step": STEP,
                    "owned_identity": SCOPE.identity(), "response_shape": expected_shape,
                    "response_echoes": {"step_object": {"name": STEP, "type": "step"}},
                    "read": {"label": "full_step_get", "request_target": SCOPE.step_target(STEP),
                             "sequence": 1, "observed_at_utc_ms": OBSERVATION_MS + 1},
                })

    def test_full_step_rejects_malformed_duplicate_and_ambiguous_raw_or_encoded_output(self):
        receipt = {}
        preview(receipt, output=OUTPUT)
        good = envelope(step_body(OUTPUT))
        duplicate = good.replace(b'"status": 404', b'"status": 200, "status": 404')
        for raw in (b'{"success":true,', duplicate,
                    envelope(step_body('{"status":404,')),
                    envelope(step_body('{"status":200,"status":404,"error":"not_found"}')),
                    envelope({**step_body(OUTPUT), "status": None}),
                    envelope({"status": "complete", "error": None, "preview": OUTPUT}),
                    json.dumps({"success": True, "result": step_body(OUTPUT), "output": OUTPUT}).encode()):
            with self.subTest(raw=raw):
                self.assertFalse(step_read(receipt, raw))
                self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "invalid_response")
                self.assertNotIn("full_step_output", receipt)
        with self.assertRaises(TypeError):
            step_read(receipt, json.loads(duplicate))
        self.assertTrue(step_read(receipt, good, sequence=10))
        self.assertEqual(receipt["full_step_output"]["read"]["sequence"], 10)
        self.assertNotIn("full_step_read_conflict", receipt)

    def test_full_step_completion_requires_exact_status_even_with_an_end_marker(self):
        end_only = {"end": "2030-01-01T00:00:00Z", "error": None, "output": OUTPUT}
        for fields in ({}, {"status": "running"}, {"status": "errored"}, {"status": "completed"}):
            body = {**end_only, **fields}
            for raw in (json.dumps(body).encode(), envelope(body)):
                with self.subTest(fields=fields, raw=raw):
                    receipt = {}
                    preview(receipt, output=OUTPUT)
                    self.assertFalse(step_read(receipt, raw))
                    self.assertNotIn("full_step_output", receipt)
        contradictory = {"success": True, "status": "running", "result": step_body(OUTPUT)}
        receipt = {}
        preview(receipt, output=OUTPUT)
        self.assertFalse(step_read(receipt, json.dumps(contradictory).encode()))
        self.assertNotIn("full_step_output", receipt)

    def test_later_full_step_status_claims_record_sticky_conflicts(self):
        versions = {}
        recheck(versions)
        noncomplete = [
            {**step_body(OUTPUT), "status": status, **legacy}
            for status in ("running", "errored")
            for legacy in ({}, {"end": "2030-01-01T00:00:00Z"})
        ]
        cases = [raw for body in noncomplete for raw in (json.dumps(body).encode(), envelope(body))]
        cases.extend(json.dumps({"success": True, "status": outer, "result": {
            **step_body(OUTPUT), "status": inner,
        }}).encode() for outer, inner in (("complete", "errored"), ("running", "complete")))
        for raw in cases:
            with self.subTest(raw=raw):
                receipt = versions.copy()
                preview(receipt, output=OUTPUT)
                self.assertFalse(step_read(receipt, raw))
                self.assertNotIn("full_step_output", receipt)
                self.assertNotIn("full_step_read_conflict", receipt)
                self.assertTrue(full_step(receipt, OUTPUT, sequence=2))
                selected = receipt["full_step_output"]
                self.assertTrue(output_version_subchecks_match(receipt, SCOPE, PINS))
                self.assertFalse(step_read(receipt, raw, sequence=3))
                conflict = receipt["full_step_read_conflict"]
                self.assertEqual(conflict["status"], "conflicting_status")
                self.assertEqual(conflict["read"]["sequence"], 3)
                self.assertFalse(full_step(receipt, OUTPUT, sequence=4))
                self.assertIs(receipt["full_step_read_conflict"], conflict)
                self.assertIs(receipt["full_step_output"], selected)
                self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

        receipt = versions.copy()
        preview(receipt, output=OUTPUT)
        self.assertTrue(full_step(receipt, OUTPUT))
        other_step = {**step_body(OUTPUT), "status": "running", "name": "private-count-transport-other"}
        self.assertFalse(step_read(receipt, envelope(other_step), sequence=2))
        self.assertEqual(receipt["full_step_read_conflict"]["status"], "identity_mismatch")

    def test_malformed_later_status_is_a_bounded_diagnostic_without_conflict(self):
        receipt = {}
        recheck(receipt)
        preview(receipt, output=OUTPUT)
        self.assertTrue(full_step(receipt, OUTPUT))
        selected = receipt["full_step_output"]
        for sequence, raw in enumerate((b'{"status":"running",', b'{"status":"running","status":"complete"}',
                                        b'{"status":null}', b'{"status":7}'), start=2):
            with self.subTest(raw=raw):
                self.assertFalse(step_read(receipt, raw, sequence=sequence))
                self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "invalid_response")
                self.assertEqual(receipt["full_step_read_diagnostic"]["read"]["sequence"], sequence)
                self.assertNotIn("full_step_read_conflict", receipt)
                self.assertIs(receipt["full_step_output"], selected)
                self.assertTrue(output_version_subchecks_match(receipt, SCOPE, PINS))

    def test_complete_full_step_missing_error_is_nonpassing_before_and_after_selection(self):
        versions = {}
        recheck(versions)
        for fields in ({}, {"output": OUTPUT}):
            body = {"status": "complete", **fields}
            for raw in (json.dumps(body).encode(), envelope(body)):
                for already_selected in (False, True):
                    with self.subTest(raw=raw, already_selected=already_selected):
                        receipt = versions.copy()
                        preview(receipt, output=OUTPUT)
                        if already_selected:
                            self.assertTrue(full_step(receipt, OUTPUT))
                            selected = receipt["full_step_output"]
                            self.assertFalse(step_read(receipt, raw, sequence=2))
                            self.assertIs(receipt["full_step_output"], selected)
                            self.assertEqual(receipt["full_step_read_conflict"]["observed_status"], "missing_error")
                        else:
                            self.assertTrue(step_read(receipt, raw))
                            selected = receipt["full_step_output"]
                            self.assertEqual(selected["status"], "missing_error")
                            self.assertNotIn("typed_output", selected)
                        self.assertFalse(full_step(receipt, OUTPUT, sequence=3))
                        self.assertIs(receipt["full_step_output"], selected)
                        self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

    def test_complete_full_step_with_null_error_but_missing_output_is_incomplete(self):
        receipt = {}
        recheck(receipt)
        preview(receipt, output=OUTPUT)
        missing_output = envelope({"status": "complete", "error": None})
        self.assertFalse(step_read(receipt, missing_output))
        self.assertNotIn("full_step_output", receipt)
        self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))
        self.assertTrue(full_step(receipt, OUTPUT, sequence=2))
        selected = receipt["full_step_output"]
        self.assertFalse(step_read(receipt, missing_output, sequence=3))
        self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "invalid_response")
        self.assertNotIn("full_step_read_conflict", receipt)
        self.assertIs(receipt["full_step_output"], selected)
        self.assertTrue(output_version_subchecks_match(receipt, SCOPE, PINS))

    def test_full_step_is_bound_to_selected_owned_instance_and_exact_step_suffix(self):
        raw = envelope(step_body(OUTPUT))
        receipt = {}
        self.assertFalse(step_read(receipt, raw))
        self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "missing_selected_step")
        preview(receipt, output=OUTPUT)
        for target in (SCOPE.instance_target, SCOPE.step_target("private-count-transport-other"),
                       replace(SCOPE, instance_id="other-instance").step_target(STEP),
                       f"{SCOPE.step_target(STEP)}&attempt=1"):
            with self.subTest(target=target):
                self.assertFalse(step_read(receipt, raw, target=target))
                self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "wrong_target")
                self.assertNotIn("request_target", receipt["full_step_read_diagnostic"]["read"])
        self.assertFalse(step_read(receipt, envelope({**step_body(OUTPUT), "name": "private-count-transport-other"})))
        self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "identity_mismatch")
        self.assertNotIn("full_step_output", receipt)

    def test_full_step_mismatch_then_exact_preserves_first_output(self):
        receipt = {}
        recheck(receipt)
        preview(receipt, output=OUTPUT)
        self.assertTrue(full_step(receipt, {**OUTPUT, "status": 200}))
        selected = receipt["full_step_output"]
        self.assertFalse(full_step(receipt, OUTPUT, sequence=2))
        self.assertIs(receipt["full_step_output"], selected)
        self.assertEqual(selected["status"], "output_mismatch")
        self.assertEqual(selected["read"]["sequence"], 1)
        self.assertEqual(receipt["full_step_read_conflict"]["observed_status"], "exact")
        self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

    def test_completed_step_failure_selects_nonpassing_evidence(self):
        for fields in ({"error": "synthetic step failure"}, {"success": False}):
            body = {**step_body(OUTPUT), **fields}
            for raw in (json.dumps(body).encode(), envelope(body)):
                with self.subTest(fields=fields, raw=raw):
                    receipt = {}
                    preview(receipt, output=OUTPUT)
                    self.assertTrue(step_read(receipt, raw))
                    self.assertFalse(full_step(receipt, OUTPUT, sequence=2))
                    self.assertEqual(receipt["full_step_output"]["status"], "step_failed")
                    self.assertNotIn("typed_output", receipt["full_step_output"])
                    self.assertNotIn("synthetic step failure", json.dumps(receipt))

    def test_full_step_exact_then_contradiction_stays_unresolved_with_bounded_diagnostics(self):
        receipt = {}
        recheck(receipt)
        preview(receipt, output=OUTPUT)
        self.assertTrue(full_step(receipt, OUTPUT))
        selected = receipt["full_step_output"]
        self.assertFalse(full_step(receipt, OUTPUT, sequence=2))
        self.assertTrue(output_version_subchecks_match(receipt, SCOPE, PINS))
        self.assertFalse(full_step(receipt, None, sequence=3))
        first_conflict = receipt["full_step_read_conflict"]
        for sequence in range(4, 80):
            self.assertFalse(full_step(receipt, OUTPUT, sequence=sequence))
        self.assertIs(receipt["full_step_output"], selected)
        self.assertEqual(selected["typed_output"], OUTPUT)
        self.assertIs(receipt["full_step_read_conflict"], first_conflict)
        self.assertEqual(first_conflict["observed_status"], "output_mismatch")
        self.assertEqual(first_conflict["read"]["sequence"], 3)
        self.assertEqual(receipt["full_step_read_diagnostic"]["read"]["sequence"], 79)
        self.assertEqual(set(receipt), {"instance_output_preview", "active_version_rechecks", "full_step_output",
                                        "full_step_read_conflict", "full_step_read_diagnostic"})
        self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

    def test_provider_shapes_allow_missing_identity_echoes_and_record_endpoint_provenance(self):
        no_echoes = {"status": "complete", "error": None, "output": OUTPUT}
        for raw in (json.dumps(no_echoes).encode(), envelope(no_echoes)):
            with self.subTest(raw=raw):
                receipt = {}
                self.assertTrue(preview(receipt, output=OUTPUT))
                self.assertEqual(receipt["instance_output_preview"]["response_echoes"], {
                    "versionId": SCOPE.workflow_version_id, "trigger.source": "api",
                })
                self.assertTrue(step_read(receipt, raw))
                step = receipt["full_step_output"]
                self.assertEqual(step["response_echoes"], {})
                self.assertEqual(step["owned_identity"], SCOPE.identity())
                self.assertEqual(step["endpoint_step"], STEP)
                self.assertEqual(step["read"]["request_target"], SCOPE.step_target(STEP))

    def test_conflicting_instance_identity_echoes_cannot_select_a_preview(self):
        for field in ("id", "instanceId", "instance_id", "workflowId", "workflow_id",
                      "workflowName", "workflow_name", "version_id"):
            with self.subTest(field=field):
                receipt = {}
                self.assertFalse(preview(receipt, output=OUTPUT, **{field: "unverified-echo"}))
                self.assertNotIn("instance_output_preview", receipt)
                diagnostic = receipt["unselected_instance_poll"]
                self.assertEqual(diagnostic["status"], "identity_mismatch")
                self.assertEqual(diagnostic["conflicting_fields"], [field])
                self.assertNotIn("unverified-echo", json.dumps(receipt))
        receipt = {}
        self.assertTrue(preview(receipt, output=OUTPUT, workflowId=SCOPE.workflow_id, id=SCOPE.instance_id))
        self.assertEqual(receipt["instance_output_preview"]["response_echoes"]["id"], SCOPE.instance_id)
        self.assertEqual(receipt["instance_output_preview"]["response_echoes"]["workflowId"], SCOPE.workflow_id)

    def test_conflicting_step_identity_echoes_are_sticky_even_before_selection(self):
        versions = {}
        recheck(versions)
        for field in ("name", "type", "workflowId", "instance_id", "versionId"):
            with self.subTest(field=field):
                receipt = versions.copy()
                preview(receipt, output=OUTPUT)
                bad = {**step_body(OUTPUT), field: "unverified-echo"}
                raw = (json.dumps(bad).encode() if field == "type" else envelope(bad))
                if field == "workflowId":
                    raw = json.dumps({"success": True, "result": step_body(OUTPUT), field: bad[field]}).encode()
                self.assertFalse(step_read(receipt, raw))
                self.assertNotIn("full_step_output", receipt)
                conflict = receipt["full_step_read_conflict"]
                self.assertEqual(conflict["conflicting_fields"], [field])
                self.assertNotIn("unverified-echo", json.dumps(receipt))
                self.assertTrue(full_step(receipt, OUTPUT, sequence=2))
                self.assertIs(receipt["full_step_read_conflict"], conflict)
                self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

    def test_subchecks_require_selected_exact_preview_typed_full_step_and_owned_version_pins(self):
        version_receipt = {}
        self.assertEqual(recheck(version_receipt), dict.fromkeys(PINS, "exact"))
        for value in ({"arbitrary-key": OUTPUT}, {**OUTPUT, "status": 200}, OUTPUT):
            with self.subTest(value=value):
                receipt = version_receipt.copy()
                preview(receipt, output=value)
                self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))
                full_step(receipt, OUTPUT)
                self.assertEqual(output_version_subchecks_match(receipt, SCOPE, PINS), value == OUTPUT)
                self.assertFalse(output_version_subchecks_match(receipt, SCOPE, {**PINS, "caller": "different-pin"}))
                self.assertFalse(output_version_subchecks_match(receipt, replace(SCOPE, instance_id="other"), PINS))
                receipt["active_version_rechecks"] = {
                    **receipt["active_version_rechecks"],
                    "workflow": {**receipt["active_version_rechecks"]["workflow"], "workflow_id": "other-workflow"},
                }
                self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))
                receipt["active_version_rechecks"] = version_receipt["active_version_rechecks"]
                receipt["full_step_output"]["typed_output"] = {**OUTPUT, "status": 404.0}
                self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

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
        full_step(receipt, OUTPUT)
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
        self.assertFalse(output_version_subchecks_match(receipt, SCOPE, PINS))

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
