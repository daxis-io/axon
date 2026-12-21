"""Loopback-only tests of the post-create COUNT evidence readers."""

import http.client
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import collect_evidence
import run_operator
from collect_evidence import EvidenceCollector, ReadFailure
from operator_evidence import ProbeReadScope

ACCOUNT = "example-account"
SCOPE = ProbeReadScope("example-id", "example-workflow", "example-instance", "example-version")
PREFIX = f"/client/v4/accounts/{ACCOUNT}"
STEP = "private-count-transport-1 /?"
WORKERS = {
    role: {"id": f"id-{role}", "name": f"script-{role}", "version_id": f"version-{role}"}
    for role in ("caller", "dispatch", "stand_in")
}
WORKFLOW = f"/workflows/{SCOPE.workflow_name}"
VERSION_LIST = f"{WORKFLOW}/versions?page=1&per_page=100"
VERSION_DETAIL = f"{WORKFLOW}/versions/{SCOPE.workflow_version_id}"
AUTH_ENV = "EXAMPLE_READ_BEARER"
BEARER = "fixture-only-bearer"
UNRETAINED = "fixture-private-payload"


def envelope(result):
    return json.dumps({"success": True, "result": result}, indent=2).encode()


def terminal(preview=None):
    return {
        "status": "complete", "versionId": SCOPE.workflow_version_id, "trigger": {"source": "api"},
        "output": {"status": 404, "error": "not_found"} if preview is None else preview,
        "steps": [{"type": "step", "name": STEP, "success": True, "attempts": [{"success": True}],
                   "config": {"retries": {"limit": 0}, "timeout": "3 seconds"}}],
        "params": {"private": UNRETAINED},
    }


def snapshot_bodies():
    version = {"id": SCOPE.workflow_version_id, "workflow_id": SCOPE.workflow_id,
               "class_name": "PrivateCountProbe"}
    return {
        WORKFLOW: {"success": True, "result": {
            "id": SCOPE.workflow_id, "name": SCOPE.workflow_name,
            "script_name": WORKERS["caller"]["name"], "class_name": "PrivateCountProbe",
        }},
        VERSION_LIST: {"success": True, "result": [version.copy()],
                       "result_info": {"count": 1, "page": 1, "per_page": 100, "total_count": 1, "total_pages": 1}},
        VERSION_DETAIL: {"success": True, "result": version},
    }


class CollectorTest(unittest.TestCase):
    def setUp(self):
        self.scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.directory = self.scratch / "evidence"
        self.enterContext(patch.dict(os.environ, {AUTH_ENV: BEARER}))
        self.requests = []
        self.snapshot_at_step = []
        self.stop = False
        self.release = threading.Event()
        self.routes = {
            SCOPE.instance_target: [envelope({"status": "running"}), envelope(terminal())],
            SCOPE.step_target(STEP): [envelope({
                "status": "complete", "error": None,
                "output": '{"status":404,"error":"not_found"}', "name": STEP, "type": "step",
            })],
            WORKFLOW: [envelope({
                "id": SCOPE.workflow_id, "name": SCOPE.workflow_name, "version_id": SCOPE.workflow_version_id,
                "script_name": WORKERS["caller"]["name"], "class_name": "PrivateCountProbe",
            })],
            f"{WORKFLOW}/versions/{SCOPE.workflow_version_id}": [envelope({
                "id": SCOPE.workflow_version_id, "workflow_id": SCOPE.workflow_id, "class_name": "PrivateCountProbe",
            })],
        }
        for role, worker in WORKERS.items():
            self.routes[f"/workers/workers/{worker['id']}"] = [envelope(worker)]
            self.routes[self.deployment_target(role)] = [envelope({"deployments": [
                self.deployment(role),
                {"id": "historical", "versions": [{"version_id": "old", "percentage": 100}]},
            ]})]

        test = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                target = self.path.removeprefix(PREFIX)
                test.requests.append((self.path, self.headers.get("Authorization")))
                if target == SCOPE.step_target(STEP):
                    test.snapshot_at_step.append((test.read_receipt(), test.terminal_raw()))
                bodies = test.routes.get(target, [])
                body = bodies.pop(0) if bodies else 500
                if body == 302:
                    self.send_response(302)
                    self.send_header("Location", "/never-follow")
                    self.end_headers()
                elif body == "blocked":
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", "100")
                    self.end_headers()
                    self.wfile.write(b"{")
                    test.release.wait(5)
                elif type(body) is int:
                    self.send_response(body)
                    self.end_headers()
                else:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            def log_message(self, *_args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.addCleanup(self.release.set)

        class LoopbackCollector(EvidenceCollector):
            def _command(self, operation, timeout, step=""):
                command = super()._command(operation, timeout, step)
                return command[:2] + [__file__, "--reader", str(server.server_port)] + command[3:]

        self.collector = LoopbackCollector(
            account_id=ACCOUNT, scope=SCOPE, workers=deepcopy(WORKERS), bearer_env=AUTH_ENV,
            directory=self.directory, stopped=lambda: self.stop,
        )
        self.create_raw = envelope({
            "id": SCOPE.instance_id, "workflow_id": SCOPE.workflow_id, "version_id": SCOPE.workflow_version_id,
        })

    def deployment_target(self, role):
        return f"/workers/scripts/{WORKERS[role]['name']}/deployments"

    def deployment(self, role, version=None):
        return {"id": f"deployment-{role}", "versions": [
            {"version_id": version or WORKERS[role]["version_id"], "percentage": 100},
        ]}

    def setup_version_observation(self):
        for target, body in snapshot_bodies().items():
            # The direct active-version recheck uses the same Workflow detail target.
            self.routes[target] = [json.dumps(body).encode()] * 3
        self.routes[SCOPE.instance_target] = [envelope(terminal())]

    def pre_create_observation(self):
        return self.collector.observe_workflow_version_before_create(time.monotonic() + 5)

    def collect(self, *, elapsed=0):
        return self.collector.collect_instance(
            self.create_raw, created_at=time.monotonic() - elapsed,
            created_at_utc_ms=time.time_ns() // 1_000_000,
        )

    def read_receipt(self):
        return json.loads((self.directory / "receipt.json").read_bytes())

    def terminal_raw(self):
        return (self.directory / "terminal-instance.raw.json").read_bytes()

    def targets(self):
        self.assertTrue(all(auth == f"Bearer {BEARER}" for _, auth in self.requests))
        self.assertTrue(all(target.startswith(PREFIX) for target, _ in self.requests))
        return [target.removeprefix(PREFIX) for target, _ in self.requests]

    def test_checkpoints_first_terminal_before_step_and_retains_active_provenance(self):
        terminal_raw = self.routes[SCOPE.instance_target][-1]
        step_raw = self.routes[SCOPE.step_target(STEP)][0]
        self.collect()
        receipt = self.collector.recheck_versions()
        self.assertTrue(receipt["output_and_versions_match"])
        self.assertEqual(receipt["verdict"], "not_hosted_qualified")
        self.assertEqual(receipt["full_step_output"]["response_shape"], "result_envelope")
        [(checkpoint, captured_raw)] = self.snapshot_at_step
        self.assertEqual(checkpoint["instance_output_preview"]["read"]["sequence"], 2)
        self.assertEqual(checkpoint["instance_terminal"]["observed_at_utc_ms"],
                         checkpoint["instance_output_preview"]["read"]["observed_at_utc_ms"])
        self.assertEqual(captured_raw, terminal_raw)
        self.assertEqual((self.directory / "full-step.raw.json").read_bytes(), step_raw)
        self.assertEqual(receipt, self.read_receipt())
        self.assertNotIn(UNRETAINED, json.dumps(receipt))
        self.assertNotIn(BEARER, json.dumps(receipt))
        self.assertEqual(self.targets(), [
            SCOPE.instance_target, SCOPE.instance_target, SCOPE.step_target(STEP),
            WORKFLOW, f"{WORKFLOW}/versions/{SCOPE.workflow_version_id}",
            *[path for role, worker in WORKERS.items()
              for path in (f"/workers/workers/{worker['id']}", self.deployment_target(role))],
        ])
        for role in WORKERS:
            self.assertEqual(receipt["active_version_rechecks"][role]["source"]["deployment_id"],
                             f"deployment-{role}")

    def test_unrecognized_preview_survives_exact_step_and_rechecks(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal(preview="[redacted]"))]
        receipt = self.collect()
        self.assertEqual(receipt["instance_output_preview"]["typed_match"], "unrecognized")
        self.assertEqual(receipt["full_step_output"]["status"], "exact")
        self.assertFalse(self.collector.recheck_versions()["output_and_versions_match"])

    def test_flat_complete_step_without_end_records_exact_output(self):
        raw = b'{"status":"complete","error":null,"output":{"status":404,"error":"not_found"}}'
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[SCOPE.step_target(STEP)] = [raw]
        receipt = self.collect()
        step = receipt["full_step_output"]
        self.assertEqual(step["response_shape"], "top_level")
        self.assertEqual(step["status"], "exact")
        self.assertEqual(step["typed_output"], {"status": 404, "error": "not_found"})
        self.assertEqual((self.directory / "full-step.raw.json").read_bytes(), raw)
        self.assertEqual(self.targets(), [SCOPE.instance_target, SCOPE.step_target(STEP)])

    def test_step_status_conflict_cannot_pass_checker(self):
        raw = b'{"status":"running","end":"x","error":null,"output":{"status":404,"error":"not_found"}}'
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[SCOPE.step_target(STEP)] = [raw]
        self.assertEqual(self.collect()["collection_failure"]["status"], "full_step_not_complete")

    def test_conflicting_step_envelope_stays_unresolved(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[SCOPE.step_target(STEP)] = [json.dumps({
            "success": True, "status": "complete", "output": {"status": 200},
            "result": {"status": "complete", "error": None, "output": {"status": 404, "error": "not_found"}},
        }).encode()]
        receipt = self.collect()
        self.assertEqual(receipt["full_step_read_diagnostic"]["status"], "invalid_response")
        self.assertNotIn("full_step_output", receipt)
        self.assertEqual(self.targets(), [SCOPE.instance_target, SCOPE.step_target(STEP)])

    def test_step_event_echo_cannot_pass_as_step_output(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[SCOPE.step_target(STEP)] = [envelope({
            "end": "x", "status": "complete", "error": None, "event_type": "some-event",
            "output": {"status": 404, "error": "not_found"},
        })]
        self.assertEqual(self.collect()["collection_failure"]["status"], "wrong_full_step_type")

    def test_first_terminal_wrong_attempt_config_never_polls_again_or_reads_step(self):
        result = terminal()
        result["steps"][0]["config"]["retries"]["limit"] = False
        first = envelope(result)
        self.routes[SCOPE.instance_target] = [first, envelope(terminal())]
        receipt = self.collect()
        self.assertEqual(receipt["collection_failure"]["status"], "unexpected_attempt_config")
        self.assertEqual(self.terminal_raw(), first)
        self.assertEqual(self.targets(), [SCOPE.instance_target])

    def test_ambiguous_create_returns_without_any_read(self):
        self.create_raw = envelope({"id": "different"})
        self.assertEqual(self.collect()["collection_failure"]["status"], "create_identity_mismatch")
        self.assertEqual(self.targets(), [])

    def test_duplicate_instance_keys_stop_without_retry(self):
        self.routes[SCOPE.instance_target] = [
            b'{"success":true,"result":{"status":"running","status":"complete"}}', envelope(terminal()),
        ]
        self.assertEqual(self.collect()["collection_failure"]["status"], "invalid_response")
        self.assertEqual(self.targets(), [SCOPE.instance_target])

    def test_mismatch_split_and_empty_deployments_stay_unresolved(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[self.deployment_target("caller")] = [envelope({"deployments": [
            self.deployment("caller", "drifted"), self.deployment("caller"),
        ]})]
        split = self.deployment("dispatch")
        split["versions"].append({"version_id": "other", "percentage": 0})
        self.routes[self.deployment_target("dispatch")] = [envelope({"deployments": [split]})]
        self.routes[self.deployment_target("stand_in")] = [envelope({"deployments": []})]
        self.collect()
        checks = self.collector.recheck_versions()["active_version_rechecks"]
        self.assertEqual(checks["caller"]["status"], "version_mismatch")
        self.assertEqual(checks["caller"]["source"]["version_id"], "drifted")
        self.assertEqual(checks["dispatch"]["status"], "read_failed")
        self.assertEqual(checks["stand_in"]["status"], "read_failed")
        self.assertFalse(self.read_receipt()["output_and_versions_match"])

    def test_missing_active_workflow_version_stays_unresolved(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[WORKFLOW] = [envelope({
            "id": SCOPE.workflow_id, "name": SCOPE.workflow_name,
            "script_name": WORKERS["caller"]["name"], "class_name": "PrivateCountProbe",
        })]
        self.collect()
        receipt = self.collector.recheck_versions()
        self.assertEqual(receipt["active_version_rechecks"]["workflow"]["status"], "read_failed")
        self.assertEqual(receipt["active_version_rechecks"]["workflow"]["source"]["active_pointer"], "omitted")
        self.assertFalse(receipt["output_and_versions_match"])
        self.assertNotIn(f"{WORKFLOW}/versions/{SCOPE.workflow_version_id}", self.targets())

    def test_point_in_time_version_match_keeps_direct_recheck_unresolved(self):
        self.setup_version_observation()
        self.assertEqual(self.pre_create_observation()["status"], "unresolved")
        self.collect()
        observation = self.collector.observe_workflow_version_after_completion()
        self.assertEqual(observation["status"], "matched")
        for phase in ("pre_create", "post_completion"):
            self.assertEqual(observation[phase]["inventory_target"], VERSION_LIST)
            self.assertEqual(observation[phase]["inventory_version"]["id"], SCOPE.workflow_version_id)
            self.assertEqual(observation[phase]["version"]["id"], SCOPE.workflow_version_id)
        self.assertEqual(observation["terminal_instance"]["response_echoes"]["versionId"], SCOPE.workflow_version_id)
        receipt = self.collector.recheck_versions()
        self.assertEqual(receipt["create_response_echoes"]["version_id"], SCOPE.workflow_version_id)
        self.assertEqual(receipt["active_version_rechecks"]["workflow"]["status"], "read_failed")
        self.assertFalse(receipt["output_and_versions_match"])
        self.assertEqual(receipt["verdict"], "not_hosted_qualified")
        self.assertEqual(receipt, self.read_receipt())
        self.assertEqual(self.targets()[:9], [
            WORKFLOW, VERSION_LIST, VERSION_DETAIL, SCOPE.instance_target, SCOPE.step_target(STEP),
            WORKFLOW, VERSION_LIST, VERSION_DETAIL, WORKFLOW,
        ])

    def test_version_observation_requires_a_pre_create_snapshot(self):
        self.setup_version_observation()
        self.collect()
        observation = self.collector.observe_workflow_version_after_completion()
        self.assertEqual(observation["status"], "unresolved")
        self.assertEqual(observation["post_completion_failure"], "missing_pre_create_observation")
        self.assertNotIn(VERSION_LIST, self.targets())

    def test_version_observation_rejects_a_snapshot_after_create_started(self):
        self.setup_version_observation()
        self.pre_create_observation()
        self.collect(elapsed=10)
        observation = self.collector.observe_workflow_version_after_completion()
        self.assertEqual(observation["post_completion_failure"], "missing_pre_create_observation")
        self.assertEqual(self.targets().count(VERSION_LIST), 1)

    def test_version_observation_rejects_terminal_version_echo_drift(self):
        self.setup_version_observation()
        self.routes[SCOPE.instance_target] = [envelope({**terminal(), "versionId": "different-version"})]
        self.pre_create_observation()
        self.collect()
        observation = self.collector.observe_workflow_version_after_completion()
        self.assertEqual(observation["status"], "unresolved")
        self.assertEqual(observation["post_completion_failure"], "instance_version_evidence_mismatch")
        self.assertEqual(self.targets().count(VERSION_LIST), 1)

    def test_version_observation_rejects_post_completion_workflow_drift(self):
        self.setup_version_observation()
        self.routes[WORKFLOW][1] = envelope({
            **snapshot_bodies()[WORKFLOW]["result"], "id": "different-workflow",
        })
        self.pre_create_observation()
        self.collect()
        observation = self.collector.observe_workflow_version_after_completion()
        self.assertEqual(observation["status"], "unresolved")
        self.assertEqual(observation["post_completion_failure"], "invalid_response")
        self.assertEqual(self.targets().count(VERSION_LIST), 1)

    def test_denied_post_completion_observation_ends_the_read_window(self):
        self.setup_version_observation()
        self.routes[VERSION_LIST][1] = 403
        self.pre_create_observation()
        self.collect()
        observation = self.collector.observe_workflow_version_after_completion()
        self.assertEqual(observation["status"], "unresolved")
        self.assertEqual(observation["post_completion_failure"], "authorization_denied")
        self.assertIsNone(self.collector.evidence_deadline)
        self.assertEqual(self.targets().count(VERSION_DETAIL), 1)

    def test_denied_pre_create_observation_prevents_instance_readback(self):
        self.setup_version_observation()
        self.routes[VERSION_LIST][0] = 403
        self.assertEqual(self.pre_create_observation()["pre_create_failure"], "authorization_denied")
        self.assertEqual(self.collect()["collection_failure"]["status"], "authorization_denied")
        self.assertEqual(self.targets(), [WORKFLOW, VERSION_LIST])

    def test_worker_identity_mismatch_never_reads_its_deployments(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes["/workers/workers/id-caller"] = [envelope({"id": "id-caller", "name": "different"})]
        self.collect()
        self.collector.recheck_versions()
        self.assertNotIn(self.deployment_target("caller"), self.targets())

    def test_denied_role_retains_prior_check_and_stops_remaining_roles(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.routes[self.deployment_target("caller")] = [403]
        self.collect()
        checks = self.collector.recheck_versions()["active_version_rechecks"]
        self.assertEqual(checks["workflow"]["status"], "exact")
        self.assertEqual(checks["caller"]["status"], "authorization_denied")
        self.assertEqual(checks["dispatch"]["status"], "not_attempted")
        self.assertEqual(checks["stand_in"]["status"], "not_attempted")
        self.assertEqual(self.targets()[-1], self.deployment_target("caller"))

    def test_stop_before_recheck_prevents_reads(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        self.collect()
        self.stop = True
        receipt = self.collector.recheck_versions()
        self.assertEqual(receipt["collection_failure"]["status"], "stopped")
        self.assertEqual(self.targets(), [SCOPE.instance_target, SCOPE.step_target(STEP)])

    def test_redirect_ends_instance_poll_and_returns_control_to_cleanup(self):
        self.routes[SCOPE.instance_target] = [302]
        cleanup = []
        try:
            self.collect()
        finally:
            cleanup.append(self.read_receipt()["collection_failure"]["status"])
        self.assertEqual(cleanup, ["read_failed"])
        self.assertEqual(self.targets(), [SCOPE.instance_target])

    def test_blocked_body_times_out_and_no_followup_poll_runs(self):
        self.routes[SCOPE.instance_target] = ["blocked"]
        self.assertEqual(self.collect(elapsed=59.5)["collection_failure"]["status"], "read_timed_out")
        self.assertEqual(self.targets(), [SCOPE.instance_target])

    def test_role_process_enforces_its_own_whole_read_deadline(self):
        self.routes[f"{WORKFLOW}/versions/{SCOPE.workflow_version_id}"] = ["blocked"]
        child = subprocess.run(self.collector._command("workflow", 0.5), capture_output=True, timeout=2)
        self.assertEqual((child.returncode, child.stdout, child.stderr), (124, b"", b""))
        self.assertEqual(self.targets(), [WORKFLOW, f"{WORKFLOW}/versions/{SCOPE.workflow_version_id}"])

    def test_receipt_write_failure_reaches_cleanup_without_step_read(self):
        self.routes[SCOPE.instance_target] = [envelope(terminal())]
        cleanup = []
        with patch.object(self.collector, "_persist", side_effect=OSError("fixture write failure")):
            with self.assertRaises(OSError):
                try:
                    self.collect()
                finally:
                    cleanup.append(self.targets())
        self.assertEqual(cleanup, [[SCOPE.instance_target]])
        self.assertEqual(self.read_receipt()["verdict"], "not_hosted_qualified")


    def run_operator(self, *, fault=None, omitted=False):
        """Exercise the real collector with loopback reads and a scripted management identity."""
        test = self
        self.setup_version_observation()
        if not omitted:
            self.routes[WORKFLOW] = [
                envelope({**snapshot_bodies()[WORKFLOW]["result"], "version_id": SCOPE.workflow_version_id})
            ] * 3
            self.routes[VERSION_DETAIL] *= 2
        names = {role: worker["name"] for role, worker in WORKERS.items()}
        names.update(workflow=SCOPE.workflow_name, instance=SCOPE.instance_id)
        created = self.created = {}
        revenue_stop_changed = False
        self.mutations = []
        self.deadlines = {}
        self.management = []
        self.absence_reads = []
        self.operator_root = self.scratch / "operator"
        self.operator_root.mkdir(mode=0o700)
        self.directory = self.operator_root / f"run-{SCOPE.workflow_name}" / "evidence"

        class Management:
            def assert_exclusive(self, deadline):
                if deadline <= time.monotonic():
                    raise TimeoutError

            def preflight(self, proposed, deadline):
                test.deadlines["provision"] = deadline
                test.assertEqual(proposed, names)
                if fault == "collision":
                    raise ReadFailure("collision_inventory_incomplete")

            def request(self, method, target, payload, deadline):
                nonlocal revenue_stop_changed
                self.assert_exclusive(deadline)
                test.assertEqual(os.environ.get(AUTH_ENV), BEARER)
                if fault == "adapter_before_instance" and (method, target) == ("POST", f"{WORKFLOW}/instances"):
                    raise run_operator.RequestNotSent("stopped")
                if method in ("POST", "DELETE", "PATCH"):
                    test.mutations.append((method, target))
                test.management.append((method, target))
                if method == "POST" and target == "/workers/workers":
                    test.assertEqual(payload, {"name": payload["name"], "subdomain": {
                        "enabled": False, "previews_enabled": False,
                    }})
                    role = next(role for role, name in names.items() if name == payload["name"])
                    if fault == "provision" and role == "dispatch":
                        raise ReadFailure("create_refused")
                    created[role] = WORKERS[role]["id"]
                    if fault == "worker_timeout" and role == "dispatch":
                        raise TimeoutError
                    return envelope(WORKERS[role])
                if method == "POST" and target == f"{WORKFLOW}/instances":
                    test.assertEqual(payload, {"instance_id": SCOPE.instance_id})
                    test.deadlines["create"] = (time.monotonic(), deadline)
                    if fault != "ambiguous_absent":
                        created["instance"] = SCOPE.instance_id
                    if fault in ("ambiguous", "ambiguous_absent"):
                        raise TimeoutError
                    if fault == "stop":
                        test.stop = True
                    return test.create_raw
                if method == "GET" and target == SCOPE.instance_target:
                    return envelope(terminal() if fault != "stop" else {"status": "running"})
                if method == "PATCH" and target == f"{SCOPE.instance_path}/status":
                    test.assertEqual(payload, {"status": "terminate", "rollback": False})
                    raise TimeoutError
                if method == "DELETE":
                    test.deadlines["cleanup"] = deadline
                    role = next(role for role, expected in {
                        "instance": SCOPE.instance_path, "workflow": WORKFLOW,
                        **{role: f"/workers/workers/{worker['id']}" for role, worker in WORKERS.items()},
                    }.items() if target == expected)
                    if fault == "teardown" and role == "dispatch":
                        raise ReadFailure("authorization_denied")
                    del created[role]
                    if fault == "stop_changes_during_teardown" and role == "dispatch":
                        revenue_stop_changed = True
                    return envelope({"instanceId": SCOPE.instance_id} if role == "instance" else {})
                raise AssertionError("unexpected management operation")

            def install(self, role, _name, worker_id, _deadline):
                test.assertEqual(created[role], worker_id)
                if role == "caller" and fault == "caller_refused":
                    raise run_operator.CallerInstallRefused("authorization_denied")
                if role == "caller" and fault == "caller_timeout":
                    created["workflow"] = SCOPE.workflow_id
                    raise TimeoutError
                return WORKERS[role]["version_id"]

            def create_workflow(self, _names, workers, _deadline):
                test.assertEqual(workers, WORKERS)
                test.management.append(("PUT", WORKFLOW))
                if fault == "workflow_refused":
                    raise run_operator.WorkflowWriteRefused("workflow_create_refused")
                created["workflow"] = SCOPE.workflow_id
                if fault == "workflow_timeout":
                    raise TimeoutError
                return SCOPE.workflow_id, SCOPE.workflow_version_id

            def verify_before_create(self, scope, workers, _deadline):
                test.assertEqual(scope, SCOPE)
                test.assertEqual(workers, WORKERS)
                test.assertNotIn("instance", created)
                if fault == "version_inventory":
                    test.routes[VERSION_LIST] = [envelope([])]
                return {role: test.deployment(role)["id"] for role in WORKERS}

            def verify_revenue_stop(self, deadline):
                self.assert_exclusive(deadline)
                test.management.append(("GET", "revenue-stop"))
                if ("POST", f"{WORKFLOW}/instances") in test.mutations:
                    if not created:
                        test.deadlines["post_teardown_stop"] = deadline
                        if revenue_stop_changed:
                            raise ReadFailure("revenue_stop_changed")
                        if fault == "post_teardown_stop_timeout":
                            raise TimeoutError
                    else:
                        test.deadlines["evidence_stop"] = deadline
                        if fault == "revenue_stop":
                            raise ReadFailure("revenue_stop_changed")
                elif fault == "revenue_stop_before_create":
                    raise ReadFailure("revenue_stop_changed")

            def verify_instance(self, scope, _deadline):
                test.assertEqual(created.get("instance"), scope.instance_id)

            def collect_trace(self, scope, workers, start, end, deadline):
                test.assertEqual(scope, SCOPE)
                test.assertEqual(workers, WORKERS)
                test.assertLessEqual(start, end)
                test.assertGreater(deadline, time.monotonic())
                test.deadlines["trace"] = deadline
                if fault == "redeploy":
                    replacement = {**test.deployment("caller"), "id": "replacement-deployment"}
                    test.routes[test.deployment_target("caller")] = [envelope({"deployments": [replacement]})]
                if fault == "trace":
                    raise ReadFailure("trace_linkage_unresolved")
                return {"status": "exact", "caller_roots": 1, "dispatch_roots": 1, "stand_in_operations": 0}

            def verify_owned(self, role, name, resource_id, _deadline):
                test.assertEqual((name, resource_id), (names[role], created[role]))

            def verify_absent(self, role, name, resource_id, deadline):
                self.assert_exclusive(deadline)
                test.assertEqual(name, names[role])
                test.absence_reads.append((role, name, resource_id))
                test.management.append(("ABSENT", role))
                if role in created:
                    raise ReadFailure("absence_unverified")

        original_save = collect_evidence._save

        def save(path, data):
            if fault == "receipt" and path.name == "receipt.json":
                # The collector already exists and owns the instance at this boundary.
                value = json.loads(data)
                if "instance_terminal" in value:
                    raise OSError("fixture checkpoint failure")
            original_save(path, data)

        class SnapshotCollector(type(self.collector)):
            def collect_instance(self, *args, **kwargs):
                evidence = super().collect_instance(*args, **kwargs)
                if fault == "trace_budget_elapsed":
                    self.evidence_deadline = time.monotonic() + 59
                return deepcopy(evidence)

            def recheck_versions(self):
                evidence = super().recheck_versions()
                if fault == "typed_step_forgery":
                    evidence["full_step_output"]["typed_output"]["status"] = 404.0
                return evidence

        original_persist = run_operator._persist
        original_operator_save = run_operator._save

        def persist(path, receipt):
            if fault == "operator_receipt" and path.name == "operator.json" and any(
                row["role"] == "instance" for row in receipt["owned"]
            ):
                raise OSError("fixture operator checkpoint failure")
            if fault == "intent_receipt" and path.name == "operator.json" and receipt.get("pending") == "instance":
                raise OSError("fixture instance intent write failure")
            original_persist(path, receipt)

        def operator_save(path, raw):
            if fault == "final_receipt" and path.name == "operator.json" and (
                json.loads(raw)["observed_instance_verdict"] == "qualified"
            ):
                raise OSError("fixture final JSON write failure")
            original_operator_save(path, raw)

        with (patch.object(collect_evidence, "_save", save), patch.object(run_operator, "_persist", persist),
              patch.object(run_operator, "_save", operator_save)):
            return run_operator.run_unsigned_count(
                Management(), names=names, account_id=ACCOUNT, bearer_env=AUTH_ENV,
                state_root=self.operator_root, stopped=lambda: self.stop,
                collector_factory=SnapshotCollector, cleanup_seconds=180,
            )

    def test_operator_runs_once_and_tears_down_in_reverse_order(self):
        receipt = self.run_operator()
        self.assertEqual(receipt["observed_instance_verdict"], "qualified")
        self.assertEqual(receipt["observed_instance_version"], SCOPE.workflow_version_id)
        self.assertEqual(receipt["strict_direct_verdict"], "qualified")
        self.assertEqual(self.deadlines["evidence_stop"] - self.deadlines["trace"], 60)
        self.assertEqual(self.deadlines["post_teardown_stop"], self.deadlines["cleanup"])
        self.assertEqual(self.management[-2:], [("ABSENT", "stand_in"), ("GET", "revenue-stop")])
        self.assertTrue(receipt["disposal_verified"])
        self.assertEqual(receipt["revenue_stop_after_teardown"], "unchanged")
        now, deadline = self.deadlines["create"]
        self.assertLessEqual(deadline - now, 60)
        self.assertGreater(deadline, now)
        self.assertLessEqual(deadline, self.deadlines["provision"])
        create = self.management.index(("POST", f"{WORKFLOW}/instances"))
        self.assertEqual(self.management[create - 1], ("GET", "revenue-stop"))
        self.assertEqual(self.mutations[-5:], [
            ("DELETE", SCOPE.instance_path), ("DELETE", WORKFLOW),
            *(("DELETE", f"/workers/workers/{WORKERS[role]['id']}")
              for role in ("caller", "dispatch", "stand_in")),
        ])
        self.assertGreater(self.deadlines["cleanup"], self.deadlines["provision"])
        self.assertEqual(self.mutations.count(("POST", f"{WORKFLOW}/instances")), 1)
        directory = self.operator_root / f"run-{SCOPE.workflow_name}"
        self.assertEqual(receipt, json.loads((directory / "operator.json").read_bytes()))
        self.assertTrue(all((self.operator_root / f"reserved-{name}").is_dir()
                            for name in receipt["names"].values()))

    def test_operator_uses_singleton_observation_without_promoting_missing_pointer(self):
        receipt = self.run_operator(omitted=True)
        self.assertEqual(receipt["observed_instance_verdict"], "qualified")
        self.assertEqual(receipt["strict_direct_verdict"], "unresolved")
        self.assertEqual(receipt, self.read_operator_receipt())
        evidence = json.loads((self.operator_root / f"run-{SCOPE.workflow_name}" / "evidence/receipt.json").read_bytes())
        self.assertFalse(evidence["output_and_versions_match"])
        self.assertEqual(evidence["active_version_rechecks"]["workflow"]["status"], "read_failed")
        self.assertEqual(evidence["active_version_rechecks"]["workflow"]["source"]["active_pointer"], "omitted")

    def test_operator_collision_prevents_any_mutation(self):
        receipt = self.run_operator(fault="collision")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(self.mutations, [])

    def test_operator_failed_singleton_observation_prevents_instance_create(self):
        receipt = self.run_operator(fault="version_inventory")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["failure"], "invalid_response")
        self.assertNotIn(("POST", f"{WORKFLOW}/instances"), self.mutations)
        self.assertEqual(len(receipt["cleanup"]), 4)

    def test_operator_provision_failure_only_cleans_acknowledged_worker(self):
        receipt = self.run_operator(fault="provision")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["pending"], "dispatch")
        self.assertEqual(self.mutations[-1], ("DELETE", f"/workers/workers/{WORKERS['stand_in']['id']}"))
        self.assertEqual(receipt["cleanup"]["dispatch"]["status"], "absent")
        self.assertEqual(receipt["cleanup"]["dispatch"]["request_outcome"], "unresolved")
        self.assertIn(("dispatch", WORKERS["dispatch"]["name"], None), self.absence_reads)
        self.assertEqual(list(receipt["cleanup"]), ["dispatch", "stand_in"])

    def test_operator_worker_create_timeout_does_not_delete_unacknowledged_shell(self):
        receipt = self.run_operator(fault="worker_timeout")
        self.assertEqual(receipt["pending"], "dispatch")
        self.assertEqual(receipt["cleanup"]["dispatch"]["status"], "unresolved")
        self.assertIn(("dispatch", WORKERS["dispatch"]["name"], None), self.absence_reads)
        self.assertEqual(self.created, {"dispatch": WORKERS["dispatch"]["id"]})
        self.assertEqual(receipt["cleanup"]["stand_in"]["status"], "absent")

    def test_operator_definite_caller_install_refusal_cleans_acknowledged_workers(self):
        receipt = self.run_operator(fault="caller_refused")
        self.assertEqual(receipt["caller_install_outcome"], "refused")
        self.assertEqual(receipt["failure"], "authorization_denied")
        self.assertNotIn("pending", receipt)
        self.assertNotIn(("PUT", WORKFLOW), self.management)
        self.assertEqual(self.created, {})
        self.assertEqual(set(receipt["cleanup"]), set(WORKERS))
        self.assertTrue(all(row["status"] == "absent" for row in receipt["cleanup"].values()))

    def test_operator_definite_workflow_refusal_cleans_acknowledged_workers(self):
        receipt = self.run_operator(fault="workflow_refused")
        self.assertEqual(receipt["failure"], "workflow_create_refused")
        self.assertNotIn("pending", receipt)
        self.assertEqual(self.created, {})
        self.assertEqual(set(receipt["cleanup"]), set(WORKERS))

    def test_operator_ambiguous_caller_activation_or_workflow_write_keeps_dependencies(self):
        for fault, phase in (("caller_timeout", "caller_activation"), ("workflow_timeout", "workflow_write")):
            with self.subTest(fault=fault):
                receipt = self.run_operator(fault=fault)
                self.assertEqual(receipt["pending"], phase)
                self.assertEqual(receipt["cleanup"]["workflow"]["status"], "unresolved")
                self.assertIn(("workflow", SCOPE.workflow_name, None), self.absence_reads)
                self.assertFalse(any(method == "DELETE" for method, _ in self.mutations))
                if fault == "caller_timeout":
                    self.assertNotIn(("PUT", WORKFLOW), self.management)
                self.operator_root.rename(self.scratch / fault)

    def test_operator_ambiguous_create_never_retries_or_deletes_unverified_instance(self):
        receipt = self.run_operator(fault="ambiguous")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["pending"], "instance")
        self.assertEqual(receipt["cleanup"]["instance"]["reason"], "absence_unverified")
        self.assertEqual(self.mutations.count(("POST", f"{WORKFLOW}/instances")), 1)
        self.assertFalse(any(method == "DELETE" for method, _target in self.mutations))

    def test_operator_ambiguous_create_with_absent_readback_keeps_ancestors(self):
        receipt = self.run_operator(fault="ambiguous_absent")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["cleanup"]["instance"]["status"], "absent")
        self.assertEqual(receipt["cleanup"]["instance"]["request_outcome"], "unresolved")
        self.assertTrue(receipt["cleanup"]["instance"]["dependencies_held"])
        self.assertEqual(self.mutations.count(("POST", f"{WORKFLOW}/instances")), 1)
        self.assertFalse(any(method == "DELETE" for method, _target in self.mutations))

    def test_operator_stop_and_termination_timeout_retain_open_cleanup(self):
        receipt = self.run_operator(fault="stop")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        targets = self.targets()
        self.assertIn(VERSION_LIST, targets)
        self.assertNotIn(SCOPE.instance_target, targets)
        self.assertNotIn(SCOPE.step_target(STEP), targets)
        self.assertEqual(self.mutations[-1], ("PATCH", f"{SCOPE.instance_path}/status"))
        self.assertEqual(receipt["cleanup"]["instance"]["reason"], "timed_out")

    def test_operator_receipt_write_failure_still_cleans(self):
        receipt = self.run_operator(fault="receipt")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["failure"], "io_failed")
        self.assertEqual(len(receipt["cleanup"]), 5)
        self.assertNotIn(SCOPE.step_target(STEP), self.targets())

    def test_operator_ownership_checkpoint_failure_retains_separate_cleanup_receipt(self):
        receipt = self.run_operator(fault="operator_receipt")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertTrue(receipt["receipt_write_failed"])
        self.assertEqual(len(receipt["cleanup"]), 5)
        cleanup = self.operator_root / f"run-{SCOPE.workflow_name}" / "cleanup.json"
        self.assertEqual(receipt["cleanup"], json.loads(cleanup.read_bytes()))

    def read_operator_receipt(self):
        path = self.operator_root / f"run-{SCOPE.workflow_name}" / "operator.json"
        return json.loads(path.read_bytes())

    def test_operator_instance_intent_write_failure_never_posts_and_cleans_stack(self):
        receipt = self.run_operator(fault="intent_receipt")
        self.assertEqual(receipt["request_not_sent"], "instance")
        self.assertTrue(receipt["receipt_write_failed"])
        self.assertNotIn("pending", receipt)
        self.assertNotIn(("POST", f"{WORKFLOW}/instances"), self.mutations)
        self.assertEqual(self.created, {})
        self.assertNotIn("instance", receipt["cleanup"])

    def test_operator_adapter_stop_before_post_cleans_stack(self):
        receipt = self.run_operator(fault="adapter_before_instance")
        self.assertEqual(receipt["request_not_sent"], "instance")
        self.assertEqual(receipt["failure"], "stopped")
        self.assertNotIn(("POST", f"{WORKFLOW}/instances"), self.mutations)
        self.assertEqual(self.created, {})

    def test_operator_final_write_failure_cannot_publish_qualification(self):
        receipt = self.run_operator(fault="final_receipt")
        self.assertTrue(receipt["receipt_write_failed"])
        self.assertEqual(len(receipt["owned"]), 5)
        self.assertEqual(len(receipt["cleanup"]), 5)
        persisted = self.read_operator_receipt()
        self.assertEqual(persisted["strict_direct_verdict"], "unresolved")
        self.assertEqual(persisted["observed_instance_verdict"], "unresolved")
        self.assertNotIn("observed_instance_version", persisted)
        recovery = self.operator_root / f"run-{SCOPE.workflow_name}" / "recovery.json"
        self.assertEqual(json.loads(recovery.read_bytes()), receipt)

    def test_operator_revenue_stop_changed_immediately_before_create(self):
        receipt = self.run_operator(fault="revenue_stop_before_create")
        self.assertEqual(receipt["failure"], "revenue_stop_changed")
        self.assertEqual(receipt["request_not_sent"], "instance")
        self.assertNotIn(("POST", f"{WORKFLOW}/instances"), self.mutations)
        self.assertEqual(self.created, {})

    def test_operator_rejects_non_integer_full_step_result_even_with_exact_status(self):
        receipt = self.run_operator(fault="typed_step_forgery")
        self.assertEqual(receipt["strict_direct_verdict"], "unresolved")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")

    def test_operator_changed_separate_revenue_stop_blocks_acceptance(self):
        receipt = self.run_operator(fault="revenue_stop")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["failure"], "revenue_stop_changed")
        self.assertEqual(len(receipt["cleanup"]), 5)

    def test_operator_stop_change_during_teardown_blocks_both_verdicts(self):
        receipt = self.run_operator(fault="stop_changes_during_teardown")
        self.assert_post_teardown_stop_unresolved(receipt, "revenue_stop_changed")

    def test_operator_post_teardown_stop_timeout_preserves_disposal(self):
        receipt = self.run_operator(fault="post_teardown_stop_timeout")
        self.assert_post_teardown_stop_unresolved(receipt, "timed_out")

    def assert_post_teardown_stop_unresolved(self, receipt, failure):
        self.assertEqual(receipt["strict_direct_verdict"], "unresolved")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertNotIn("observed_instance_version", receipt)
        self.assertEqual(receipt["revenue_stop_after_evidence"], "unchanged")
        self.assertEqual(receipt["revenue_stop_after_teardown"], "unresolved")
        self.assertEqual(receipt["failure"], failure)
        self.assertTrue(receipt["disposal_verified"])
        self.assertEqual(self.created, {})
        self.assertEqual(self.management[-2:], [("ABSENT", "stand_in"), ("GET", "revenue-stop")])
        self.assertEqual(self.deadlines["post_teardown_stop"], self.deadlines["cleanup"])
        self.assertEqual(self.read_operator_receipt(), receipt)

    def test_operator_same_version_redeploy_stays_unresolved(self):
        receipt = self.run_operator(fault="redeploy")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(len(receipt["cleanup"]), 5)
        self.assertNotIn("observed_instance_version", receipt)
        evidence = self.read_receipt()
        self.assertEqual(evidence["active_version_rechecks"]["caller"]["source"]["deployment_id"],
                         "replacement-deployment")

    def test_operator_reservation_rejects_overlap_before_any_adapter_call(self):
        receipt = self.run_operator()
        names = {**receipt["names"], "workflow": "second-workflow"}
        with self.assertRaises(FileExistsError):
            run_operator.run_unsigned_count(
                None, names=names, account_id=ACCOUNT, bearer_env=AUTH_ENV,
                state_root=self.operator_root, stopped=lambda: False,
            )

    def test_operator_teardown_denial_keeps_remaining_dependent_resources(self):
        receipt = self.run_operator(fault="teardown")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["cleanup"]["dispatch"]["reason"], "authorization_denied")
        self.assertNotIn("stand_in", receipt["cleanup"])

    def test_operator_expired_trace_budget_leaves_time_for_final_versions(self):
        receipt = self.run_operator(fault="trace_budget_elapsed")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["trace"]["reason"], "deadline_elapsed")
        self.assertNotIn("trace", self.deadlines)
        self.assertIn(self.deployment_target("stand_in"), self.targets())

    def test_operator_unresolved_trace_still_reads_final_versions(self):
        receipt = self.run_operator(fault="trace")
        self.assertEqual(receipt["observed_instance_verdict"], "unresolved")
        self.assertEqual(receipt["trace"]["reason"], "trace_linkage_unresolved")
        self.assertIn(self.deployment_target("stand_in"), self.targets())


class WorkflowVersionSnapshotTest(unittest.TestCase):
    def test_only_complete_single_version_inventories_are_admitted(self):
        for change in (
            {"total_count": 2}, {"total_pages": 2}, {"cursor": "next"}, {"page": 2}, {"count": True},
        ):
            with self.subTest(change=change):
                bodies = snapshot_bodies()
                bodies[VERSION_LIST]["result_info"].update(change)
                self.assert_snapshot_rejected(bodies)

        bodies = snapshot_bodies()
        del bodies[VERSION_LIST]["result_info"]["total_count"]
        del bodies[VERSION_LIST]["result_info"]["total_pages"]
        self.assert_snapshot_rejected(bodies)

    def test_extra_or_mismatched_versions_and_scope_are_rejected(self):
        for target, key, value in (
            (WORKFLOW, "version_id", "conflicting-active-version"),
            (VERSION_LIST, "id", "other-version"),
            (VERSION_LIST, "workflow_id", "other-workflow"),
            (VERSION_DETAIL, "id", "other-version"),
            (VERSION_DETAIL, "workflow_id", "other-workflow"),
            (VERSION_DETAIL, "class_name", "OtherClass"),
        ):
            with self.subTest(target=target, key=key):
                bodies = snapshot_bodies()
                result = bodies[target]["result"]
                row = result[0] if target == VERSION_LIST else result
                row[key] = value
                self.assert_snapshot_rejected(bodies)

        bodies = snapshot_bodies()
        bodies[VERSION_LIST]["result"].append({**bodies[VERSION_LIST]["result"][0], "id": "extra-version"})
        self.assert_snapshot_rejected(bodies)

    def assert_snapshot_rejected(self, bodies):
        def get(target):
            return json.dumps(bodies[target]).encode()

        with self.assertRaises(ValueError):
            collect_evidence._workflow_version_snapshot(get, SCOPE, WORKERS["caller"]["name"])


if __name__ == "__main__":
    if sys.argv[1:2] == ["--reader"]:
        port = int(sys.argv[2])
        with patch.object(collect_evidence, "_connection",
                          lambda timeout: http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)):
            sys.exit(collect_evidence._reader(sys.argv[3:]))
    unittest.main()
