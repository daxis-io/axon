import base64
import contextlib
import fcntl
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import io
import os
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, call, patch

import launch  # pyright: ignore[reportImplicitRelativeImport]


RETAINED_REVISION = "fe06f1238bb0d64f521ab9e4f37ce3e4328ae35c"
PR_HEAD_REVISION = "31210aabe5212545f852b2a07b7ba4d149bab59f"


def configuration(path) -> dict[str, Any]:
    return {
        "id": "offline-export",
        "account": "a" * 32,
        "port": 38888,
        "tool_path": "/usr/bin:/bin",
        "deadline_ms": launch.now_ms() + 800_000,
        "handoff_seconds": 50,
        "fixture_bucket": "fixtures-test",
        "exchange_bucket": "exchange-test",
        "control_bucket": "control-test",
        "prefix": "offline/export/",
        "owner": "offline operator",
        "budget": {"application_cap_usd": 1, "provider_reserve_usd": 10,
                   "decision": "offline decision", "billing_owner": "offline billing owner"},
        "files": {name: {"path": str(path / name), "sha256": char * 64}
                  for name, char in (("benchmark", "b"), ("dataset", "d"), ("pricing", "a"))},
    }


def result_record(cfg, state=None):
    return {"contract_version": 3, "execution_id": cfg["id"],
            "deadline_at_ms": cfg["deadline_ms"] - 60_000,
            "state": state if state is not None else {"Published": {"seal": {"key": "mock-seal"}}}}


def score(cfg) -> tuple[dict[str, Any], dict[str, Any]]:
    digest = {"rows": 1, "value": "offline", "types": ["Int64"]}
    receipt = {"execution_id": cfg["id"], "mode": launch.MODE, "state": "may_have_submitted",
               "execution_root": f"r2://{cfg['exchange_bucket']}/{cfg['prefix']}x/{cfg['id']}/"}
    return {
        "mode": launch.MODE, "target": "cloudflare",
        "fixture_sha256": cfg["files"]["dataset"]["sha256"],
        "source": {"revision": RETAINED_REVISION, "tracked_tree": "clean",
                   "binary_sha256": cfg["files"]["benchmark"]["sha256"]},
        "settings": {"pinned_w2_execution_id": cfg["id"], "workloads": ["W2"], "concurrency": [1],
                     "reps": 0, "deadline_ms": 600_000, "fixture_prefix": "1g/",
                     "catalog": f"fact=r2://{cfg['fixture_bucket']}/1g/fact/,dim=r2://{cfg['fixture_bucket']}/1g/dim/",
                     "control_bucket": cfg["control_bucket"], "stop_owner": cfg["owner"],
                     "spend_cap_usd": cfg["budget"]["application_cap_usd"],
                     "pinned_versions": [{"table": "fact", "version": 0}, {"table": "dim", "version": 0}]},
        "runs": [{"execution_id": cfg["id"], "status": 200, "workload": "W2",
                  "oracle": "identical", "native_invocations": 0, "actual_digest": digest,
                  "expected_digest": digest, "publication_seal": {"key": "mock-seal"}}],
        "verdict": {"all_identical": True},
    }, receipt


def profile(cfg, confirmed):
    return {"launch": {"execution_id": cfg["id"], "deadline": cfg["deadline_ms"],
                       "label": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "reserved_at": launch.now_ms()},
            "stop": {"confirmed": confirmed, "receipt": {"execution_id": cfg["id"],
                     "publication_fenced": confirmed, "fence": {"failed": []}}}}


@contextlib.contextmanager
def loopback(directory, cfg, ambiguous=False):
    calls = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_POST(self):
            calls.append((self.path, self.headers.get("x-axon-coordinator-secret")))
            if self.path == "/v1/queries":
                receipt = launch.get_json(directory / "score.json.submission.json")
                if receipt["execution_id"] != cfg["id"]:
                    self.send_error(409)
                    return
                if ambiguous:
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
            if self.path == launch.PROFILE + "stop" and ambiguous:
                self.reply({"error": "private_export_unavailable"}, 503)
                return
            self.reply({"status": "offline"})

        def do_GET(self):
            calls.append((self.path, self.headers.get("x-axon-coordinator-secret")))
            self.reply(profile(cfg, ambiguous is False))

        def reply(self, data, status=200):
            self.send_response(status)
            self.end_headers()
            self.wfile.write(launch.encode(data))

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port, calls
        finally:
            server.shutdown()
            thread.join()


class FakeOperator(launch.Operator):
    def __init__(self, cfg, directory, failure=None):
        super().__init__(cfg, {"management": "offline", "coordinator": "offline"},
                         directory, time.monotonic() + 800, directory / "interlock")
        self.calls = []
        self.failure = failure

    def stage(self, name, result=None) -> Any:
        self.calls.append(name)
        if self.failure == name:
            raise launch.Refused(name)
        return result

    def verify_leases(self):
        return self.stage("leases", {})

    def version(self, role, *, check_serving=True):
        if role == "closed" and "rollback" in self.calls:
            if self.failure == "rollback":
                raise launch.Refused("still serving active")
            return self.stage("verify-closed-after-drain", role)
        return self.stage("verify-" + role, role)

    def apps(self, verify_images=False):
        return self.stage("apps", {role: {"instances": [], "durable_objects": []}
                                   for role in ("coordinator", "native")})

    def w1(self, phase):
        return self.stage("w1-" + phase, True)

    def bridge_start(self):
        return self.stage("bridge")

    def wait_bridge_ready(self):
        self.bridge_start()
        self.start_guest_forward()
        self.stage("bridge-ready")

    def local_drain(self):
        return self.stage("listeners", True)

    def aws_exclusion(self):
        return self.stage("aws-preflight", {"state": "stopped"})

    def seed_stop(self):
        self.retain("seed", {})
        return self.stage("seed", "mock-etag")

    def fetch(self, scope, bucket, key, name):
        return b"{}", {"ETag": "mock-etag"}

    def aws(self, scope, *args):
        return self.stage("resume")

    def listing(self, scope, bucket, prefix, keys):
        return self.stage("listing")

    def deploy(self, role):
        if role == "active":
            self.may_activate = True
        self.stage("deploy-" + role)

    def serving_active(self):
        return self.stage("verify-serving", True)

    def wait_fresh(self):
        return self.stage("claim-fresh", {"launch": None})

    def benchmark(self):
        card, receipt = score(self.cfg)
        self.retain("score.json.submission", receipt)
        # Exercise the same pre-POST artifact name as #301.
        self.retain("score", card)
        self.stage("benchmark")

    def stop_profile(self):
        return self.stage("profile-stop", profile(self.cfg, self.failure != "benchmark"))

    def rollback(self):
        return self.stage("rollback", "closed")

    def retired_stop(self):
        return self.stage("retired", True)

    def fence(self):
        if self.failure == "unknown-fence":
            raise launch.Refused("unknown fence")
        return self.stage("fence", result_record(self.cfg))

    def ledger(self):
        return self.stage("ledger", {"executions": 1})

    def drain(self, initial):
        return self.stage("drain", {"zero_native": self.failure != "native"})

    def revoke(self):
        return self.stage("revoke", {role: self.failure != "revocation" for role in launch.SCOPES})

    def fallback_fence(self):
        return self.stage("fallback", {"publication_fenced": True})

    def meter(self, profile, drain):
        return self.stage("meter", {})


class Lifecycle(unittest.TestCase):
    def run_fake(self, scenario):
        with tempfile.TemporaryDirectory() as root:
            cfg = configuration(Path(root))
            op = FakeOperator(cfg, Path(root), scenario)
            rc = op.run()
            return rc, op.calls, launch.get_json(op.dir / "closeout.json"), op.interlock.exists()

    def test_closed_verified_export_keeps_billing_pending(self):
        rc, calls, result, held = self.run_fake(None)
        self.assertEqual(rc, 0)
        self.assertFalse(held)
        self.assertTrue(result["closure_verified"])
        self.assertEqual(result["result"], "verified_with_billing_pending")
        self.assertTrue(result["billing_reconciliation"]["reserve_held"])
        for before, after in (("aws-preflight", "seed"), ("seed", "bridge-ready"), ("bridge-ready", "deploy-active"),
                              ("verify-serving", "claim-fresh"), ("claim-fresh", "resume"),
                              ("resume", "benchmark"), ("profile-stop", "rollback"),
                              ("rollback", "drain"), ("drain", "fence"), ("fence", "revoke"),
                              ("drain", "meter")):
            self.assertLess(calls.index(before), calls.index(after))

    def test_ambiguous_benchmark_closes_without_replay_or_parity(self):
        rc, calls, result, held = self.run_fake("benchmark")
        self.assertEqual(rc, 2)
        self.assertEqual(calls.count("benchmark"), 1)
        self.assertIn("fallback", calls)
        self.assertTrue(result["closure_verified"])
        self.assertFalse(result["verified_parity"])
        self.assertTrue(held)

    def test_preflight_errors_never_activate(self):
        for scenario in ("leases", "verify-closed", "apps", "w1-before", "seed", "aws-preflight"):
            with self.subTest(scenario=scenario):
                rc, calls, _, held = self.run_fake(scenario)
                self.assertEqual(rc, 2)
                self.assertNotIn("deploy-active", calls)
                self.assertNotIn("benchmark", calls)
                self.assertIn("listeners", calls)
                self.assertIn("revoke", calls)
                if scenario == "aws-preflight":
                    self.assertNotIn("seed", calls)
                self.assertFalse(held)

    def test_bridge_readiness_gates_activation_and_preserves_seed(self):
        for scenario, expected in (
            ("bridge-exit", {"step": "bridge-start", "category": "process-exit", "exit_code": 7}),
            ("guest-occupied", {"step": "guest-vacancy", "category": "unverified"}),
            ("guest-unconfirmed", {"step": "guest-forward", "category": "confirmation-missing"}),
            ("guest-stall", {"step": "guest-listener", "category": "listener-stalled"}),
            ("guest-wildcard", {"step": "guest-listener", "category": "listener-stalled"}),
            ("no-spare-time", {"step": "bridge-start", "category": "deadline"}),
            ("health-stall", {"step": "door-health", "category": "listener-stalled"}),
            ("bad-status", {"step": "door-health", "category": "invalid-reply", "http_status": 503}),
            ("bad-body", {"step": "door-health", "category": "invalid-reply", "http_status": 200}),
            ("bad-guest-reply", {"step": "door-health", "category": "invalid-reply"}),
            ("closed-drift", {"step": "closed-serving", "category": "unverified"}),
            ("ready", None),
        ):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as root:
                cfg = configuration(Path(root))
                cfg.update(door="offline-door", versions={"closed": {"id": "offline-closed"}},
                           handoff_seconds=1)
                if scenario != "health-stall":
                    cfg["guest"] = {"ssh": "/offline/ssh", "config": "/offline/config", "host": "offline-guest",
                                    "python": "/offline/python", "launcher": "/offline/launcher"}
                op = FakeOperator(cfg, Path(root))
                clock = time.monotonic()
                if scenario == "no-spare-time":
                    op.end = clock + launch.WORK + launch.TAIL + cfg["handoff_seconds"]

                def sleep(seconds):
                    nonlocal clock
                    clock += seconds

                def start_bridge():
                    op.bridge = Mock(poll=Mock(return_value=7 if scenario == "bridge-exit" else None))

                def transport(args, env, timeout, *, payload=None):
                    self.assertGreater(timeout, 0)
                    if "seed" in op.calls:
                        self.assertLessEqual(timeout, cfg["handoff_seconds"])
                    self.assertIn("offline-guest", args)
                    if args[-1].endswith("--guest-listeners"):
                        if op.forward is None:
                            op.calls.append("guest-vacancy")
                            if scenario == "guest-occupied" and "seed" in op.calls:
                                return [f"127.0.0.1:{cfg['port']}"]
                            return []
                        op.calls.append("guest-listeners")
                        if scenario == "guest-stall":
                            return []
                        address = "0.0.0.0" if scenario == "guest-wildcard" else "127.0.0.1"
                        return [f"{address}:{cfg['port']}"]
                    self.assertTrue(args[-1].endswith("--guest-bridge-health"))
                    self.assertEqual(op.calls[-1], "guest-listeners")
                    self.assertEqual(launch.decode(payload)["port"], cfg["port"])
                    self.assertLessEqual(launch.decode(payload)["timeout"], timeout)
                    op.calls.append("door-health")
                    if scenario == "bad-status":
                        return [503, False]
                    if scenario == "bad-body":
                        return [200, False]
                    if scenario == "bad-guest-reply":
                        return {"private": "http://address.invalid/?secret=never-retain"}
                    return [200, True]

                def start_forward():
                    self.assertEqual(op.calls[-1], "guest-vacancy")
                    op.calls.append("guest-forward")
                    op.forward = Mock(poll=Mock(return_value=None))
                    if scenario != "guest-unconfirmed":
                        op.forward_ready.set()

                def serves(door, version):
                    self.assertEqual((door, version), ("offline-door", "offline-closed"))
                    return op.stage("verify-closed-serving", scenario != "closed-drift")

                with patch.object(op, "wait_bridge_ready", launch.Operator.wait_bridge_ready.__get__(op)), \
                        patch.object(op, "bridge_start", side_effect=start_bridge), \
                        patch.object(op, "start_guest_forward", side_effect=start_forward), \
                        patch.object(op, "serves", side_effect=serves), \
                        patch.object(launch, "run_command", side_effect=transport), \
                        patch.object(launch, "bridge_health", side_effect=TimeoutError("private address")), \
                        patch.object(launch.time, "monotonic", side_effect=lambda: clock), \
                        patch.object(launch.time, "sleep", side_effect=sleep):
                    self.assertEqual(op.run(), 2 if expected else 0)
                receipt = op.dir / "bridge-readiness-failure.json"
                self.assertEqual((op.dir / "seed.json").read_bytes(), b"{}")
                if expected:
                    self.assertEqual(launch.get_json(op.dir / "interrupted-phase.json"), "bridge-readiness")
                    self.assertTrue({"listeners", "revoke"} <= set(op.calls))
                    self.assertTrue({"deploy-active", "resume", "benchmark"}.isdisjoint(op.calls))
                    if scenario in ("guest-occupied", "guest-unconfirmed"):
                        self.assertTrue({"guest-listeners", "door-health"}.isdisjoint(op.calls))
                        self.assertEqual("guest-forward" in op.calls, scenario == "guest-unconfirmed")
                    for name in ("activation-intent", "resume-intent", "benchmark-intent"):
                        self.assertFalse((op.dir / f"{name}.json").exists())
                    self.assertFalse(op.interlock.exists())
                    doc = launch.get_json(receipt)
                    elapsed = doc.pop("elapsed_ms")
                    self.assertIs(type(elapsed), int)
                    self.assertLessEqual(0, elapsed)
                    self.assertLessEqual(elapsed, 1000)
                    self.assertEqual(doc, expected)
                else:
                    self.assertFalse(receipt.exists())
                    order = ["seed", "guest-forward", "guest-listeners", "door-health",
                             "verify-closed-serving", "deploy-active",
                             "verify-serving", "claim-fresh", "resume", "benchmark"]
                    self.assertEqual([stage for stage in op.calls if stage in order], order)

    def test_activation_budget_is_rechecked_after_durable_writes_and_at_dispatch(self):
        for delay in ("activation-intent", "interlock", "dispatch"):
            with self.subTest(delay=delay), tempfile.TemporaryDirectory() as root:
                directory = Path(root)
                cfg = configuration(directory)
                cfg.update(door="offline-door", versions={"active": {"id": "offline-active"}},
                           wrangler="/offline/wrangler")
                op = FakeOperator(cfg, directory)
                wall = launch.now_ms()
                monotonic = time.monotonic()
                write_receipt = launch.write_receipt

                def write(path, data):
                    nonlocal wall, monotonic
                    write_receipt(path, data)
                    if delay == path.stem:
                        if delay == "activation-intent":
                            wall += 100_000
                        else:
                            monotonic += 100

                def dispatch_timeout(seconds):
                    nonlocal monotonic
                    if delay == "dispatch":
                        monotonic += 100
                    return launch.Operator.operation_timeout(op, seconds)

                with patch.object(op, "deploy", wraps=launch.Operator.deploy.__get__(op)) as deploy, \
                        patch.object(op, "operation_timeout", side_effect=dispatch_timeout), \
                        patch.object(launch, "write_receipt", side_effect=write), \
                        patch.object(launch, "now_ms", side_effect=lambda: wall), \
                        patch.object(launch.time, "monotonic", side_effect=lambda: monotonic), \
                        patch.object(launch, "run_command") as command:
                    self.assertEqual(op.run(), 2)
                self.assertEqual(deploy.call_count, int(delay == "dispatch"))
                command.assert_not_called()
                self.assertFalse(op.may_activate)
                self.assertTrue({"resume", "benchmark", "claim-fresh"}.isdisjoint(op.calls))
                self.assertTrue({"listeners", "revoke"} <= set(op.calls))
                self.assertEqual((directory / "seed.json").read_bytes(), b"{}")
                self.assertTrue((directory / "activation-intent.json").exists())
                self.assertTrue(op.interlock.exists())
                self.assertFalse((directory / "resume-intent.json").exists())
                self.assertFalse((directory / "benchmark-intent.json").exists())
                self.assertEqual(launch.get_json(directory / "interrupted-phase.json"), "activate")

    def test_mutation_errors_still_restore(self):
        for scenario in ("deploy-active", "verify-serving", "claim-fresh", "resume", "profile-stop"):
            with self.subTest(scenario=scenario):
                rc, calls, _, _ = self.run_fake(scenario)
                self.assertIn("rollback", calls)
                self.assertIn("drain", calls)
                self.assertEqual(calls.count("deploy-active"), 1)
                if scenario != "profile-stop":
                    self.assertEqual(rc, 2)
                    self.assertNotIn("benchmark", calls)

    def test_drain_failure_preserves_emergency_and_revocation_time(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)
            op = FakeOperator(configuration(path), path)

            phase_ends = []

            def fail_drain(_):
                phase_ends.append(op.phase_end)
                raise launch.Refused("offline drain timed out")

            def revoke():
                phase_ends.append(op.phase_end)
                return dict.fromkeys(launch.SCOPES, True)

            with patch.object(op, "drain", side_effect=fail_drain), patch.object(
                op, "revoke", side_effect=revoke,
            ) as revocation:
                self.assertEqual(op.run(), 2)
            revocation.assert_called_once()
            self.assertEqual(phase_ends, [
                op.closeout_end - launch.REVOCATION_RESERVE - launch.EMERGENCY_ROLLBACK_RESERVE,
                op.closeout_end,
            ])
            self.assertTrue(op.interlock.exists())

    def test_unverified_closure_never_succeeds_or_unlocks_campaign(self):
        for scenario in ("rollback", "verify-closed-after-drain", "listeners", "unknown-fence",
                         "native", "drain", "w1-after", "revocation"):
            with self.subTest(scenario=scenario):
                rc, calls, result, held = self.run_fake(scenario)
                self.assertEqual(rc, 2)
                self.assertEqual(calls.count("benchmark"), 1)
                self.assertFalse(result["closure_verified"])
                self.assertTrue(held)
                self.assertLess(calls.index("drain"), calls.index("revoke"))
                self.assertLess(calls.index("w1-after"), calls.index("revoke"))
                if scenario in ("rollback", "verify-closed-after-drain"):
                    self.assertEqual(calls.count("rollback"), 2)
                if scenario == "revocation":
                    self.assertEqual(result["unconfirmed_revocations"], list(launch.SCOPES))


class Closeout(unittest.TestCase):
    def operator(self, path, admission_bindings=()):
        cfg = configuration(path)
        cfg.update(door="private-door", namespace="b" * 32)
        version = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        bindings = [{"name": "COORDINATOR", "namespace_id": cfg["namespace"]}, *admission_bindings]
        bindings.sort(key=lambda row: row["name"])
        digest = hashlib.sha256(launch.encode(bindings)).hexdigest()
        cfg["versions"] = {"closed": {"id": version, "bindings_sha256": digest, "script_etag": "a" * 64}}
        op = launch.Operator(cfg, {"management": "workers-bearer", "provisioning": "tokens-bearer"},
                             path, time.monotonic() + 800, path / "lock")
        provider = [
            {"id": version, "resources": {"bindings": bindings, "script": {"etag": "a" * 64}}},
            {"enabled": False, "previews_enabled": False}, [], [],
        ]
        return op, version, provider

    def deployment(self, version, sequence):
        return {"id": f"{sequence:08x}-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                "created_on": f"2026-01-01T00:00:{sequence:02d}Z", "strategy": "percentage",
                "versions": [{"version_id": version, "percentage": 100}]}

    @contextlib.contextmanager
    def rollback_provider(self, op, provider, reads, deploy):
        now = time.monotonic()
        events = []
        closed_pin = op.cfg["versions"]["closed"]["id"]
        versions_path = f"/workers/scripts/private-door/versions/{closed_pin}"
        paths = dict(zip((versions_path, "/workers/scripts/private-door/subdomain",
                          "/workers/services/private-door/environments/production/routes",
                          "/workers/domains/records?service=private-door&environment=production"), provider))
        history = Mock(side_effect=reads)

        def cf(path):
            if path == "/workers/scripts/private-door/deployments?page=1":
                events.append("read")
                return {"deployments": history()}
            return paths[path]

        def write(role):
            events.append("deploy")
            deploy(role)

        def sleep(seconds):
            nonlocal now
            now += seconds

        with patch.object(op, "cf", side_effect=cf), patch.object(op, "deploy", side_effect=write), \
                patch.object(launch.time, "monotonic", side_effect=lambda: now), \
                patch.object(launch.time, "sleep", side_effect=sleep):
            yield events

    def test_management_routes_worker_readback_deploy_and_bridge(self):
        op, version, provider = self.operator(Path("/"))
        op.cfg.update(wrangler="/offline/wrangler")
        op.cfg["files"]["bridge"] = {"path": "/offline/bridge.js", "sha256": "a" * 64}
        history = {"deployments": [self.deployment(version, 1)]}
        with patch.object(launch, "http_json", side_effect=[
            {"success": True, "result": item} for item in (*provider, history)
        ]) as http:
            self.assertEqual(op.version("closed"), version)
        account = f"/client/v4/accounts/{op.cfg['account']}"
        auth = {"Authorization": "Bearer workers-bearer"}
        self.assertEqual([request.args for request in http.call_args_list], [
            ("api.cloudflare.com", account + path, auth) for path in (
                f"/workers/scripts/private-door/versions/{version}",
                "/workers/scripts/private-door/subdomain",
                "/workers/services/private-door/environments/production/routes",
                "/workers/domains/records?service=private-door&environment=production",
                "/workers/scripts/private-door/deployments?page=1",
            )
        ])
        self.assertTrue(all(request.kwargs["method"] == "GET" for request in http.call_args_list))

        with patch.object(launch, "run_command") as deploy, patch.object(launch, "sha", return_value="a" * 64), \
                patch.object(launch.socket, "socket"), patch.object(launch.subprocess, "Popen") as bridge:
            op.deploy("closed")
            op.bridge_start()
        self.assertEqual(deploy.call_args.args[0][:3], ["/offline/wrangler", "versions", "deploy"])
        self.assertEqual(bridge.call_args.args[0][:2], ["/offline/wrangler", "dev"])
        self.assertEqual(deploy.call_args.args[1], bridge.call_args.kwargs["env"])
        self.assertEqual(deploy.call_args.args[1]["CLOUDFLARE_API_TOKEN"], "workers-bearer")
        self.assertNotIn("tokens-bearer", deploy.call_args.args[1].values())
        self.assertFalse(deploy.call_args.kwargs["capture"])
        self.assertEqual(bridge.call_args.kwargs["stderr"], subprocess.DEVNULL)
        self.assertEqual(bridge.call_args.kwargs["stdout"], subprocess.DEVNULL)

    def test_rollback_observes_stale_readback_after_acknowledgement(self):
        op, closed, provider = self.operator(Path("/"))
        active = [self.deployment("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 1)]
        restored = [self.deployment(closed, 2), *active]
        writes = Mock()
        with self.rollback_provider(op, provider, [active, active, restored, restored], writes) as trace:
            self.assertEqual(op.rollback(), closed)
        self.assertEqual(trace, ["read", "deploy", "read", "read", "read"])
        writes.assert_called_once_with("closed")

    def test_rollback_confirms_ambiguous_committed_write_without_retry(self):
        op, closed, provider = self.operator(Path("/"))
        active = [self.deployment("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 1)]
        restored = [self.deployment(closed, 2), *active]
        writes = Mock(side_effect=OSError("response lost"))
        reads = [active, OSError("read lost"), active, restored, restored]
        with self.rollback_provider(op, provider, reads, writes) as trace:
            self.assertEqual(op.rollback(), closed)
        self.assertEqual(trace, ["read", "deploy", "read", "read", "read", "read"])
        writes.assert_called_once_with("closed")

    def test_rollback_recovers_after_failed_writes_and_unavailable_reads(self):
        op, closed, provider = self.operator(Path("/"))
        active = [self.deployment("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 1)]
        restored = [self.deployment(closed, 2), *active]
        writes_at = []

        def write(_):
            writes_at.append(time.monotonic())
            if len(writes_at) < 4:
                raise launch.Refused("known unsuccessful write")

        def read():
            if len(writes_at) == 1 and time.monotonic() - writes_at[0] < 2:
                raise OSError("read unavailable")
            return restored if len(writes_at) == 4 else active

        writes = Mock(side_effect=write)
        with self.rollback_provider(op, provider, read, writes) as trace:
            self.assertEqual(op.rollback(), closed)
        self.assertEqual(writes.call_args_list, [call("closed")] * 4)
        self.assertTrue(all(later - earlier >= launch.ROLLBACK_OBSERVATION
                            for earlier, later in zip(writes_at, writes_at[1:])))
        self.assertTrue(all(trace[index - 1] == "read" for index, item in enumerate(trace) if item == "deploy"))

    def test_repeated_rollback_failures_end_at_the_phase_deadline(self):
        op, _, provider = self.operator(Path("/"))
        op.phase_end = time.monotonic() + 4.5
        unavailable = Mock(side_effect=OSError("read unavailable"))
        writes = Mock(side_effect=OSError("write failed"))
        with self.rollback_provider(op, provider, unavailable, writes) as trace:
            with self.assertRaisesRegex(launch.Refused, "rollback deadline"):
                op.rollback()
        self.assertEqual(trace, ["read", "deploy", "read", "read", "read", "read"])
        writes.assert_called_once_with("closed")

    def test_closed_version_rejects_present_admission_flags_including_zero(self):
        for flag in launch.ADMISSION_FLAGS:
            for value in ("0", "1"):
                with self.subTest(flag=flag, value=value):
                    flags = [{"name": flag, "type": "plain_text", "text": value}]
                    op, _, provider = self.operator(Path("/"), flags)
                    with patch.object(op, "cf", side_effect=provider), self.assertRaisesRegex(
                        launch.Refused, "closed version has admission flags",
                    ):
                        op.version("closed", check_serving=False)

    def test_exhausted_rollback_deadline_prevents_another_write(self):
        op, _, _ = self.operator(Path("/"))
        op.phase_end = time.monotonic() - 1
        with patch.object(op, "deploy") as deploy, self.assertRaises(launch.Refused):
            op.rollback()
        deploy.assert_not_called()

    def test_serving_uses_first_api_row_and_ignores_historical_allocation(self):
        op, closed, _ = self.operator(Path("/"))
        active = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        for current, older in ((active, closed), (closed, active)):
            for same_timestamp in (False, True):
                current_row = self.deployment(current, 2)
                older_row = self.deployment(older, 1)
                if same_timestamp:
                    older_row["created_on"] = current_row["created_on"]
                with self.subTest(current=current, same_timestamp=same_timestamp), patch.object(
                    op, "cf", return_value={"deployments": [current_row, older_row]},
                ) as cf:
                    self.assertEqual(op.serves("private-door", closed), current == closed)
                cf.assert_called_once_with("/workers/scripts/private-door/deployments?page=1")

    def test_serving_rejects_inconsistent_history_malformed_identity_and_split(self):
        op, closed, _ = self.operator(Path("/"))
        active = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        older = self.deployment(closed, 1)
        latest = self.deployment(active, 2)
        for broken in (latest, {**latest, "id": "bad"}, {**latest, "id": older["id"]},
                       {**latest, "created_on": "2026-01-01T00:00:02"}):
            with self.subTest(broken=broken), patch.object(
                op, "cf", return_value={"deployments": [older, broken]},
            ), self.assertRaises(launch.Refused):
                op.serves("private-door", closed)
        latest["versions"] = [{"version_id": closed, "percentage": 50},
                              {"version_id": active, "percentage": 50}]
        with patch.object(op, "cf", return_value={"deployments": [latest, older]}):
            self.assertFalse(op.serves("private-door", closed))

    def token_scope(self, op):
        tokens = {role: f"{i:032x}" for i, role in enumerate(launch.SCOPES)}
        op.creds["scopes"] = {role: {"id": i} for role, i in tokens.items()}
        return tokens

    def token_page(self, ids, page, total):
        return {"success": True, "errors": [], "result": [{"id": i} for i in ids],
                "result_info": {"count": len(ids), "page": page, "per_page": 50, "total_count": total}}

    def test_lease_preflight_uses_token_bearer_for_inventory_and_exact_details(self):
        with tempfile.TemporaryDirectory() as directory:
            op, closed, _ = self.operator(Path(directory))
            tokens = self.token_scope(op)
            expires = launch.iso(op.cfg["deadline_ms"] + 1_000_000)
            policies = [{"effect": "allow"}]
            digest = hashlib.sha256(launch.encode(policies)).hexdigest()
            for pair in op.creds["scopes"].values():
                pair.update(expires_on=expires, policies_sha256=digest)
            ids = list(tokens.values())
            account = f"/client/v4/accounts/{op.cfg['account']}"
            worker_path = account + "/workers/scripts/private-door/deployments?page=1"
            inventory_path = account + "/tokens?include_expired=true&per_page=50&page="
            unrelated = [f"{i:032x}" for i in range(10, 55)]
            first_page = self.token_page(ids[:-1] + unrelated[:44], 1, 52)
            second_page = self.token_page([ids[-1], unrelated[-1]], 2, 52)

            def provider(host, path, headers, *, method, timeout):
                self.assertEqual((host, method), ("api.cloudflare.com", "GET"))
                if path == worker_path:
                    self.assertEqual(headers, {"Authorization": "Bearer workers-bearer"})
                    return {"success": True, "result": {"deployments": [self.deployment(closed, 1)]}}
                self.assertEqual(headers, {"Authorization": "Bearer tokens-bearer"})
                if path == inventory_path + "1":
                    return first_page
                if path == inventory_path + "2":
                    return second_page
                self.assertIn(path, [f"{account}/tokens/{i}" for i in ids])
                return {"success": True, "result": {"id": path.rsplit("/", 1)[1], "status": "active",
                                                   "expires_on": expires, "policies": policies}}

            with patch.object(launch, "http_json", side_effect=provider) as http:
                self.assertTrue(op.serves("private-door", closed))
                op.retain("leases-before", op.verify_leases())
            self.assertEqual([c.args[1] for c in http.call_args_list],
                             [worker_path, inventory_path + "1", inventory_path + "2",
                              *(f"{account}/tokens/{i}" for i in ids)])
            self.assertEqual(op.verified_leases, set(launch.SCOPES))
            evidence = (op.dir / "leases-before.json").read_bytes()
            self.assertEqual(launch.decode(evidence), {
                role: {"expires_on": expires, "policies_sha256": digest} for role in launch.SCOPES
            })
            for secret in ("workers-bearer", "tokens-bearer", *ids, *unrelated):
                self.assertNotIn(secret.encode(), evidence)

            with patch.object(launch, "http_json", side_effect=launch.Refused("HTTP 403")) as http, \
                    self.assertRaises(launch.Refused):
                op.verify_leases()
            http.assert_called_once()

            # Unrelated tokens can fill the inventory even when one launch lease is missing.
            missing = self.token_page([unrelated[-1], "f" * 32], 2, 52)
            with patch.object(launch, "http_json", side_effect=[first_page, missing]) as http, \
                    self.assertRaisesRegex(launch.Refused, "approved leases missing"):
                op.verify_leases()
            self.assertEqual([request.args[1] for request in http.call_args_list],
                             [inventory_path + "1", inventory_path + "2"])

    def test_revocation_checks_paginated_absence_after_all_seven_deletes(self):
        with tempfile.TemporaryDirectory() as directory:
            op, _, _ = self.operator(Path(directory))
            tokens = self.token_scope(op)
            ids = list(tokens.values())
            op.verified_leases.add(launch.SCOPES[0])
            now = time.monotonic()
            op.phase_end = now + launch.REVOCATION_RESERVE
            token_path = f"/client/v4/accounts/{op.cfg['account']}/tokens"
            events = []

            def http(host, path, headers, *, method, timeout):
                nonlocal now
                self.assertEqual((host, headers), ("api.cloudflare.com", {"Authorization": "Bearer tokens-bearer"}))
                events.append((method, path, timeout))
                now += timeout
                if method == "DELETE":
                    index = ids.index(path.removeprefix(token_path + "/"))
                    if index < 2:
                        raise OSError("DELETE reply lost")
                    return {"success": True, "result": {"id": ids[index]}}
                if path.endswith("page=1"):
                    return self.token_page([f"{i:032x}" for i in range(10, 60)], 1, 51)
                return self.token_page([ids[2]], 2, 51)

            with patch.object(launch, "http_json", side_effect=http), \
                    patch.object(launch.time, "monotonic", side_effect=lambda: now):
                result = op.revoke()
            self.assertEqual(events[:7], [("DELETE", f"{token_path}/{i}", launch.TOKEN_DELETE_TIMEOUT)
                                          for i in ids])
            self.assertEqual([method for method, _, _ in events[7:]], ["GET", "GET"])
            self.assertEqual(list(result.values()), [True, False, False, True, True, True, True])

    def test_revocation_leaves_auth_failure_or_incomplete_inventory_unconfirmed(self):
        failures = [
            launch.Refused("HTTP 401"),
            {"success": False, "errors": [{"code": 10000}], "result": None},
            self.token_page([], 1, 1),
        ]
        with tempfile.TemporaryDirectory() as directory:
            for index, failed_read in enumerate(failures):
                with self.subTest(index=index):
                    path = Path(directory) / str(index)
                    path.mkdir()
                    op, _, _ = self.operator(path)
                    ids = list(self.token_scope(op).values())
                    replies = [{"success": True, "result": {"id": i}} for i in ids] + [failed_read]
                    with patch.object(launch, "http_json", side_effect=replies) as http:
                        result = op.revoke()
                    self.assertEqual(http.call_count, 8)
                    self.assertFalse(any(result.values()))


class AppContract(unittest.TestCase):
    def setUp(self):
        cfg = configuration(Path("/"))
        cfg.update(namespace="b" * 32, wrangler="/offline/wrangler")
        cfg["apps"] = {
            "coordinator": {"id": "a" * 8 + "-aaaa-aaaa-aaaa-" + "a" * 12,
                            "image": "coordinator", "digest": "c" * 64,
                            "instance_type": "standard-1", "max_instances": 2},
            "native": {"id": "b" * 8 + "-bbbb-bbbb-bbbb-" + "b" * 12,
                       "image": "native", "digest": "d" * 64, "namespace": "d" * 32,
                       "instance_type": "standard-2", "max_instances": 1},
        }
        self.op = launch.Operator(cfg, {"management": "workers-bearer", "provisioning": "tokens-bearer",
                                       "registry": "registry-only"}, Path("/"),
                                  time.monotonic() + 800, Path("/lock"))
        self.actor = {"id": "a" * 64, "assigned_at": "2026-01-01T00:00:00Z"}
        self.empty_inventory: dict[str, list] = {"instances": [], "durable_objects": []}
        self.rows = {"coordinator": {**self.empty_inventory, "durable_objects": [
            {"id": self.actor["id"], "deployment_id": None, "placement_id": None}
        ]}, "native": self.empty_inventory}
        self.tuples = {
            "coordinator": {"vcpu": 0.5, "memory_mib": 4096, "disk": {"size_mb": 8000}},
            "native": {"vcpu": 1, "memory_mib": 6144, "disk": {"size_mb": 12000}},
        }
        self.apps = {
            role: {"id": pin["id"], "account_id": cfg["account"],
                   "durable_objects": {"namespace_id": pin.get("namespace", cfg["namespace"])},
                   "scheduling_policy": "default", "max_instances": pin["max_instances"],
                   "configuration": {"image": f"registry.cloudflare.com/{cfg['account']}/{pin['image']}:"
                                              f"{RETAINED_REVISION}", **self.tuples[role]}}
            for role, pin in cfg["apps"].items()
        }

    def wrangler(self, args, env, timeout):
        self.assertEqual(env["CLOUDFLARE_API_TOKEN"], "workers-bearer")
        self.assertEqual(env["WRANGLER_WRITE_LOGS"], "false")
        self.assertEqual(env["WRANGLER_LOG_SANITIZE"], "true")
        self.assertNotIn("tokens-bearer", env.values())
        self.assertNotIn("workers-bearer", args)
        self.assertEqual(args[:3], ["/offline/wrangler", "containers", "info"])
        self.assertEqual(args[4:], ["--json", "--config", "/bridge.json"])
        role = next(role for role, app in self.apps.items() if app["id"] == args[3])
        return self.apps[role]

    def inventory_response(self, path, *, next_page=None):
        prefix = f"/client/v4/accounts/{self.op.cfg['account']}/containers/dash/applications/"
        for role, app in self.apps.items():
            if path == f"{prefix}{app['id']}/instances?per_page=50":
                actors = [self.actor] if role == "coordinator" else []
                result = {"instances": [], "durable_objects": actors}
                return {"success": True, "errors": [], "result": result,
                        "result_info": {"per_page": 50, "next_page_token": next_page}}
        self.fail(f"Unexpected inventory request: {path}")

    def inventory_http(self, host, path, headers, *, method, timeout):
        self.assertEqual((host, method), ("api.cloudflare.com", "GET"))
        self.assertEqual(headers, {"Authorization": "Bearer workers-bearer"})
        return self.inventory_response(path)

    def test_apps_accept_named_and_exact_tuple_with_separate_registry_readback(self):
        def provider(host, path, headers, **options):
            if host == "registry.cloudflare.com":
                role = path.split("/")[3]
                return "sha256:" + self.op.cfg["apps"][role]["digest"]
            return self.inventory_http(host, path, headers, **options)

        for representation in ("tuple", "tuple with display", "named"):
            for role, pin in self.op.cfg["apps"].items():
                resources = self.tuples[role]
                if representation == "tuple with display":
                    display = "8GB" if role == "coordinator" else "12GB"
                    resources = {**resources, "disk": {**resources["disk"], "size": display}}
                if representation == "named":
                    resources = {"instance_type": pin["instance_type"]}
                self.apps[role]["configuration"] = {"image": self.apps[role]["configuration"]["image"],
                                                    **resources}
            with self.subTest(representation=representation):
                with patch.object(launch, "run_command", side_effect=self.wrangler), \
                        patch.object(launch, "http_json", side_effect=provider) as http:
                    self.assertEqual(self.op.apps(verify_images=True), self.rows)
                auth = base64.b64encode(b"v1:registry-only").decode()
                registry_reads = [request for request in http.call_args_list
                                  if request.args[0] == "registry.cloudflare.com"]
                for request, role in zip(registry_reads, self.apps, strict=True):
                    self.assertEqual(request.args[:2], ("registry.cloudflare.com",
                                     f"/v2/{self.op.cfg['account']}/{role}/manifests/{RETAINED_REVISION}"))
                    self.assertEqual(request.args[2]["Authorization"], f"Basic {auth}")
                    self.assertEqual(request.kwargs, {"method": "HEAD", "header": "Docker-Content-Digest"})

    def test_apps_reject_ambiguous_malformed_or_drifted_config(self):
        native = self.apps["native"]
        instance = self.tuples["native"]
        image = native["configuration"]["image"]
        for resources in (
            {}, {"instance_type": "standard-1"}, {"instance_type": None},
            {"instance_type": "standard-2", **instance}, {"instance_type": "standard-1", **instance},
            {"instance_type": "standard-2", "disk": {}},
            {"vcpu": 1, "memory_mib": 6144}, {**instance, "vcpu": True}, {**instance, "vcpu": "1"},
            {**instance, "memory_mib": 6144.0}, {**instance, "memory_mib": "6144"},
            {**instance, "disk": 12000}, {**instance, "disk": {"size_mb": 12000.0}},
            {**instance, "disk": {"size_mb": 12000, "other": 1}}, {**instance, "disk": {"size_mb": 8000}},
            {**instance, "disk": {"size_mb": 12000, "size": "8GB"}},
            {**instance, "disk": {"size_mb": 12000, "size": 12}},
            {**instance, "disk": {"size_mb": 12000, "size": None}},
            {**instance, "disk": {"size": "12GB"}},
            {**instance, "disk": {"size_mb": 12000, "size": "12GB", "other": 1}},
            self.tuples["coordinator"],
        ):
            with self.subTest(resources=resources), patch.object(launch, "run_command", side_effect=self.wrangler), \
                    patch.object(launch, "http_json", side_effect=self.inventory_http), self.assertRaises(launch.Refused):
                native["configuration"] = {"image": image, **resources}
                self.op.apps()
        native["configuration"] = {"image": image, **instance}
        for key, value in (("account_id", "e" * 32), ("durable_objects", {"namespace_id": "e" * 32}),
                           ("scheduling_policy", "durable_object"), ("max_instances", True),
                           ("max_instances", 2), ("configuration", {"image": image + "-other", **instance})):
            with self.subTest(key=key, value=value), patch.dict(native, {key: value}), \
                    patch.object(launch, "run_command", side_effect=self.wrangler), \
                    patch.object(launch, "http_json", side_effect=self.inventory_http), self.assertRaises(launch.Refused):
                self.op.apps()

    def test_inventory_accepts_exact_empty_live_terminal_response(self):
        # Keep the shape of the sanitized coordinator and native dashboard readbacks.
        terminal = {"success": True, "errors": [], "messages": [],
                    "result": {"instances": [], "durable_objects": []}, "result_info": {"per_page": 50}}
        prefix = f"/client/v4/accounts/{self.op.cfg['account']}/containers/dash/applications"
        for role, app in self.apps.items():
            with self.subTest(role=role), patch.object(launch, "http_json", return_value=terminal) as http:
                self.assertEqual(self.op.app_inventory(app["id"]), self.empty_inventory)
                http.assert_called_once()
                self.assertEqual(http.call_args.args, ("api.cloudflare.com",
                    f"{prefix}/{app['id']}/instances?per_page=50", {"Authorization": "Bearer workers-bearer"}))
                self.assertEqual(http.call_args.kwargs["method"], "GET")

    def test_inventory_refuses_malformed_dashboard_pages_without_leaking_payload(self):
        terminal = {"success": True, "errors": [], "result": self.empty_inventory,
                    "result_info": {"per_page": 50}}
        pin = self.apps["coordinator"]["id"]
        actor = {"id": self.actor["id"]}
        for name, response in (
            ("non-object envelope", []),
            ("missing success", {key: value for key, value in terminal.items() if key != "success"}),
            ("false success", {**terminal, "success": False}),
            ("non-boolean success", {**terminal, "success": 1}),
            ("nonempty errors", {**terminal, "errors": [{"message": "workers-bearer tokens-bearer"}]}),
            ("non-list errors", {**terminal, "errors": {}}),
            ("missing errors", {key: value for key, value in terminal.items() if key != "errors"}),
            ("missing result", {key: value for key, value in terminal.items() if key != "result"}),
            ("non-object result", {**terminal, "result": []}),
            ("missing pagination envelope", {key: value for key, value in terminal.items() if key != "result_info"}),
            ("non-object pagination envelope", {**terminal, "result_info": []}),
            ("missing deployments", {**terminal, "result": {"durable_objects": []}}),
            ("non-list deployments", {**terminal, "result": {"instances": {}}}),
            ("non-list actors", {**terminal, "result": {**self.empty_inventory, "durable_objects": None}}),
            *((f"bad deployment {row!r}", {**terminal, "result": {"instances": [row]}})
              for row in (None, {}, {"id": 1}, {"id": ""}, {"id": " "})),
            *((f"bad actor {row!r}", {**terminal, "result": {"instances": [], "durable_objects": [row]}})
              for row in (None, {}, {"id": "g" * 64}, {"id": "a" * 63}, {"id": 1},
                          {**actor, "deployment_id": []}, {**actor, "placement_id": False},
                          {**actor, "deployment_id": ""}, {**actor, "placement_id": " "})),
            *((f"bad metadata {info!r}", {**terminal, "result_info": info})
              for info in ({"per_page": value} for value in (None, 0, -1, True, 50.0, "50", 51))),
            *((f"bad cursor {cursor!r}", {**terminal, "result_info": {"per_page": 50, "next_page_token": cursor}})
              for cursor in (False, [], 1, "", " ")),
            ("unexpected current cursor", {**terminal, "result_info": {"per_page": 50, "page_token": "other"}}),
        ):
            with self.subTest(name=name), patch.object(launch, "http_json", return_value=response) as http:
                with self.assertRaises(launch.Refused) as refused:
                    self.op.app_inventory(pin)
                http.assert_called_once()
                for secret in ("workers-bearer", "tokens-bearer"):
                    self.assertNotIn(secret, str(refused.exception))

    def test_inventory_follows_empty_page_and_rejects_conflicting_cursor_echo(self):
        pin = self.apps["coordinator"]["id"]
        terminal = {"success": True, "errors": [], "result": self.empty_inventory}
        first = {**terminal, "result_info": {"per_page": 50, "next_page_token": "second"}}
        for info, matches_request in (
            ({"per_page": 50, "page_token": "second"}, True),
            ({"next_page_token": None}, True),
            ({"per_page": 50, "page_token": "other"}, False),
            ({"per_page": 50, "page_token": None}, False),
            ({"per_page": 50, "page_token": 1}, False),
        ):
            with self.subTest(info=info), patch.object(
                launch, "http_json", side_effect=[first, {**terminal, "result_info": info}],
            ) as http:
                if matches_request:
                    self.assertEqual(self.op.app_inventory(pin), self.empty_inventory)
                else:
                    with self.assertRaisesRegex(launch.Refused, "placement inventory pagination mismatch"):
                        self.op.app_inventory(pin)
                self.assertEqual(http.call_count, 2)
                self.assertTrue(http.call_args.args[1].endswith("?per_page=50&page_token=second"))

    def test_inventory_keeps_deployments_from_later_pages(self):
        pin = self.apps["coordinator"]["id"]
        path = f"/client/v4/accounts/{self.op.cfg['account']}/containers/dash/applications/{pin}/instances"
        first = self.inventory_response(path + "?per_page=50", next_page="+next&")
        deployment = {"id": "b" * 8 + "-bbbb-bbbb-bbbb-" + "b" * 12}
        last = {"success": True, "errors": [], "result": {"instances": [deployment]},
                "result_info": {"per_page": 50}}
        with patch.object(launch, "http_json", side_effect=[first, last]) as http:
            inventory = self.op.app_inventory(pin)
        self.assertEqual(inventory["instances"], [deployment["id"]])
        self.assertEqual(inventory["durable_objects"], self.rows["coordinator"]["durable_objects"])
        self.assertFalse(launch.app_unplaced(inventory))
        self.assertEqual([request.args for request in http.call_args_list], [
            ("api.cloudflare.com", path + suffix, {"Authorization": "Bearer workers-bearer"})
            for suffix in ("?per_page=50", "?per_page=50&page_token=%2Bnext%26")
        ])
        self.assertTrue(all(request.kwargs["method"] == "GET" for request in http.call_args_list))
        with patch.object(launch, "http_json", return_value=first), \
                self.assertRaisesRegex(launch.Refused, "invalid placement inventory cursor"):
            self.op.app_inventory(pin)

    def test_drain_refuses_active_actor_or_ambiguous_assignment_until_deadline(self):
        actor = self.rows["coordinator"]["durable_objects"][0]
        blocking = (
            {**self.empty_inventory, "instances": ["deployment-id"]},
            *({**self.empty_inventory, "durable_objects": [{**actor, "deployment_id": d, "placement_id": p}]}
              for d, p in (("deployment-id", None), (None, "placement-id"), (None, ""))),
        )
        for inventory in blocking:
            rows = {"coordinator": inventory, "native": self.empty_inventory}
            now = time.monotonic()
            with self.subTest(inventory=inventory), \
                    patch.object(self.op, "apps", return_value=rows) as apps, patch.object(launch.time, "sleep"), \
                    patch.object(launch.time, "monotonic", side_effect=[now, now, now, now + launch.DRAIN]), \
                    self.assertRaisesRegex(launch.Refused, "Cloudflare placements still active"):
                self.op.drain({"coordinator": set()})
            apps.assert_called_once()

    def test_drain_accepts_historical_actor_without_assignment(self):
        with patch.object(self.op, "apps", return_value=self.rows):
            drained = self.op.drain({"coordinator": set()})
        self.assertEqual(drained["rows"], self.rows)
        self.assertEqual(drained["coordinator_ids"], [self.actor["id"]])
        self.assertTrue(drained["zero_native"])

    def test_native_rows_refuse_preflight_and_defeat_zero_native_closeout(self):
        for inventory in (self.rows["coordinator"], {**self.empty_inventory, "instances": ["deployment-id"]}):
            rows = {**self.rows, "native": inventory}
            with self.subTest(native=inventory), patch.multiple(
                self.op, verify_leases=Mock(), version=Mock(), local_drain=Mock(), revoke=Mock(),
            ), patch.object(self.op, "apps", return_value=rows), patch.object(self.op, "retain") as retain, \
                    patch.object(self.op, "w1") as w1, patch.object(self.op, "deploy") as deploy:
                self.assertEqual(self.op.run(), 2)
                retain.assert_any_call("interrupted-phase", "preflight")
                w1.assert_not_called()
                deploy.assert_not_called()

            with patch.object(self.op, "apps", side_effect=[rows, self.rows]), patch.object(launch.time, "sleep"):
                receipt = self.op.drain({"coordinator": set()})
            self.assertFalse(receipt["zero_native"])

    def test_management_bearer_reads_only_attributed_provider_usage(self):
        receipt = profile(self.op.cfg, True)
        drain = {"observed_at_ms": launch.now_ms(), "coordinator_ids": [self.actor["id"]]}
        response = {"data": {"viewer": {"accounts": []}}}
        with patch.object(launch, "http_json", return_value=response) as http:
            evidence = self.op.meter(receipt, drain)
        http.assert_called_once()
        self.assertEqual(http.call_args.args, ("api.cloudflare.com", "/client/v4/graphql",
                                              {"Authorization": "Bearer workers-bearer"}))
        self.assertEqual(http.call_args.kwargs["method"], "POST")
        query = http.call_args.kwargs["data"]
        self.assertIn("containersUsageAdaptiveGroups", query["query"])
        self.assertEqual(query["variables"], {"account": self.op.cfg["account"],
                                              "label": evidence["label"], **evidence["window"]})
        self.assertEqual(evidence["response"], response)
        self.assertEqual(evidence["observed_instances"], drain["coordinator_ids"])


class Protocol(unittest.TestCase):
    def test_guest_forward_accepts_only_exact_protocol_ack_on_its_debug_pipe(self):
        cfg = configuration(Path("/"))
        cfg["guest"] = {"ssh": "/offline/ssh", "config": "/offline/config", "host": "offline-guest"}
        endpoint = f"127.0.0.1:{cfg['port']}"
        ack = f"debug1: remote forward success for: listen {endpoint}, connect {endpoint}".encode()
        for message, confirmed in (
            (ack + b"\r\n", True),
            (ack + b"\n", True),
            (ack.replace(b"success", b"failure") + b"\n", False),
            (ack.replace(endpoint.encode(), b"127.0.0.1:1", 1) + b"\n", False),
            (b"x" * 4096 + ack + b"\n", False),
            (ack, False),
        ):
            with self.subTest(message=message[:90]):
                op = FakeOperator(cfg, Path("/"))
                log = io.BytesIO(message)
                with patch.object(launch.subprocess, "Popen", return_value=Mock(stdout=log)) as popen, \
                        patch.object(launch.threading, "Thread") as thread:
                    op.start_guest_forward()
                args = popen.call_args.args[0]
                for flag in ("StrictHostKeyChecking=yes", "ExitOnForwardFailure=yes", "ControlPath=none",
                             "ControlMaster=no", "ForkAfterAuthentication=no", "PermitLocalCommand=no"):
                    self.assertIn(flag, args)
                self.assertEqual(args[args.index("-R") + 1], f"{endpoint}:{endpoint}")
                self.assertEqual(args[args.index("-E") + 1], "/dev/fd/1")
                self.assertEqual(popen.call_args.kwargs["stdout"], subprocess.PIPE)
                self.assertEqual(popen.call_args.kwargs["stderr"], subprocess.DEVNULL)
                worker = thread.call_args.kwargs
                worker["target"](*worker["args"])
                self.assertEqual(op.forward_ready.is_set(), confirmed)

    def test_bridge_health_requires_exact_unauthenticated_door_reply(self):
        for status, body, ready in ((200, b"ok", True), (200, b"ok\n", False), (503, b"ok", False)):
            with self.subTest(status=status, body=body):
                calls = []

                class HealthHandler(BaseHTTPRequestHandler):
                    def do_GET(self):
                        calls.append((self.path, self.headers.get("x-axon-coordinator-secret")))
                        self.send_response(status)
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)

                    def log_message(self, _format, *_args):
                        pass

                with HTTPServer(("127.0.0.1", 0), HealthHandler) as server:
                    thread = threading.Thread(target=server.handle_request, daemon=True)
                    thread.start()
                    try:
                        self.assertEqual(launch.bridge_health(server.server_port, 2), [status, ready])
                    finally:
                        thread.join(timeout=2)
                self.assertEqual(calls, [("/healthz", None)])

    def test_loopback_response_and_drop_after_receipt(self):
        for ambiguous in (False, True):
            with self.subTest(ambiguous=ambiguous), tempfile.TemporaryDirectory() as root:
                directory = Path(root)
                cfg = configuration(directory)
                _, receipt = score(cfg)
                with loopback(directory, cfg, ambiguous) as (port, calls):
                    hdr = {"x-axon-coordinator-secret": "offline-secret"}

                    def request(path, method):
                        return launch.http_json("127.0.0.1", path, hdr, port=port, method=method, timeout=2)

                    self.assertEqual(request("/v1/estimates", "POST")["status"], "offline")
                    launch.write_receipt(directory / "score.json.submission.json", launch.encode(receipt))
                    if ambiguous:
                        with self.assertRaises(launch.http.client.RemoteDisconnected):
                            request("/v1/queries", "POST")
                    else:
                        self.assertEqual(request("/v1/queries", "POST")["status"], "offline")
                    stop_delivery = launch.http_json("127.0.0.1", launch.PROFILE + "stop", hdr,
                                                     port=port, method="POST", timeout=2, keep_status=True)
                    self.assertEqual(stop_delivery["status"], 503 if ambiguous else 200)
                    if ambiguous:
                        self.assertEqual(stop_delivery["body"]["error"], "private_export_unavailable")
                    stop = request(launch.PROFILE + "receipt", "GET")
                    self.assertEqual(launch.stop_confirmed(stop, cfg), not ambiguous)
                    self.assertEqual(calls.count(("/v1/queries", "offline-secret")), 1)

    def test_config_requires_the_retained_merge_and_matching_identities(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary).resolve()
            cfg = configuration(root)
            cfg.update(
                source=RETAINED_REVISION, namespace="b" * 32, door="door", leaf="leaf",
                aws={"account": "1" * 12, "instance": "i-" + "a" * 8,
                     "region": "test-1", "profile": "offline"},
                prior_w1={"namespace": "c" * 32, "bucket": "old-control",
                          "exchange_bucket": "old-exchange", "key": "w1/_ops/stop.json",
                          "sha256": "a" * 64},
                versions={role: {"id": f"00000000-0000-0000-0000-{i:012x}",
                                 "bindings_sha256": "a" * 64, "script_etag": "a" * 64}
                          for i, role in enumerate(("closed", "active", "leaf"))},
                apps={role: {"id": f"00000000-0000-0000-0000-{i:012x}",
                             "image": role, "digest": "a" * 64, "instance_type": "test",
                             "max_instances": 1, "namespace": "d" * 32}
                      for i, role in enumerate(("coordinator", "native"))},
                aws_cli="/bin/sh", wrangler="/bin/sh",
                campaign_lock=str(root / "lock"), evidence_dir=str(root / "evidence"),
            )
            for role in ("benchmark", "front_door", "worker_bundle", "bridge", "dataset", "pricing"):
                path = root / role
                path.write_text(role)
                cfg["files"][role] = {"path": str(path), "sha256": launch.sha(path)}

            def identity(role, revision):
                path = root / f"{role}.build.txt"
                path.write_text(f"source_sha={revision}\ntracked_tree=clean\n")
                path.chmod(0o600)
                return {"path": str(path), "sha256": launch.sha(path)}

            cfg["identities"] = {role: identity(role, RETAINED_REVISION)
                                 for role in ("benchmark", "guarded_native", "workers")}
            config_path = root / "config.json"
            config_path.touch(mode=0o600)

            def read_config(doc):
                config_path.write_bytes(launch.encode(doc))
                return launch.config(config_path)

            self.assertEqual(read_config(cfg), cfg)
            with self.assertRaisesRegex(launch.Refused, "W1 namespace reused"):
                read_config({**cfg, "namespace": cfg["prior_w1"]["namespace"]})
            for revision in (PR_HEAD_REVISION, "0" * 40):
                with self.subTest(revision=revision), self.assertRaisesRegex(launch.Refused, "wrong runtime candidate"):
                    read_config({**cfg, "source": revision})
            for role in cfg["identities"]:
                cfg["identities"][role] = identity(role, PR_HEAD_REVISION)
                with self.subTest(role=role), self.assertRaisesRegex(launch.Refused, "retained artifact source mismatch"):
                    read_config(cfg)
                cfg["identities"][role] = identity(role, RETAINED_REVISION)

    def test_exact_score_and_terminal_record_required(self):
        cfg = configuration(Path("/"))
        doc, receipt = score(cfg)
        launch.verify_score(doc, receipt, cfg, result_record(cfg))
        doc["source"]["revision"] = PR_HEAD_REVISION
        with self.assertRaisesRegex(launch.Refused, "scorecard candidate identity mismatch"):
            launch.verify_score(doc, receipt, cfg, result_record(cfg))
        for changes in ({"actual_digest": None}, {"native_invocations": 1}, {"oracle": "failed"},
                        {"publication_seal": {"key": "other"}}):
            card, receipt = score(cfg)
            card["runs"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(launch.Refused):
                launch.verify_score(card, receipt, cfg, result_record(cfg))
        for state in ("Running", {"Cancelled": {"fenced": False}}, {"DeadlineExceeded": {"fenced": False}}):
            with self.subTest(state=state), self.assertRaises(launch.Refused):
                launch.execution_state(result_record(cfg, state), cfg)
        for state in ("Cancelled", "DeadlineExceeded"):
            self.assertEqual(launch.execution_state(result_record(cfg, {state: {"fenced": True}}), cfg),
                             state)
        wrong_id = {**result_record(cfg), "execution_id": "_wrong"}
        with self.assertRaises(launch.Refused):
            launch.execution_state(wrong_id, cfg)

    def test_out_of_window_deadlines(self):
        cfg = configuration(Path("/"))
        with patch.object(launch, "now_ms", return_value=1_000_000):
            for delta in (659_999, 709_999, 900_001):
                with self.subTest(delta=delta), self.assertRaises(launch.Refused):
                    launch.deadline_window({**cfg, "deadline_ms": 1_000_000 + delta}, True)
            launch.deadline_window({**cfg, "deadline_ms": 1_710_000}, True)
            launch.deadline_window({**cfg, "deadline_ms": 1_660_000}, False)
        with patch.object(launch, "now_ms", return_value=1_000), patch.object(
                launch.time, "monotonic", return_value=9):
            self.assertEqual(launch.remaining(101_000, 10), 1)

    def test_seed_is_conditional_create_and_exact_readback(self):
        for mismatch in (False, True):
            with self.subTest(mismatch=mismatch), tempfile.TemporaryDirectory() as root:
                cfg = configuration(Path(root))
                op = FakeOperator(cfg, Path(root))
                with patch.object(op, "listing") as listing, patch.object(op, "aws") as aws, patch.object(
                    op, "fetch", side_effect=lambda *_: (
                        b"wrong" if mismatch else (op.dir / "seed.json").read_bytes(),
                        {"ETag": '"' + "a" * 32 + '"'},
                    ),
                ):
                    if mismatch:
                        with self.assertRaises(launch.Refused):
                            launch.Operator.seed_stop(op)
                    else:
                        launch.Operator.seed_stop(op)
                    aws.assert_called_once()
                    self.assertIn(("--if-none-match", "*"), list(zip(
                        aws.call_args.args, aws.call_args.args[1:])))
                    self.assertEqual(listing.call_count, 2 if mismatch else 3)

    def test_fresh_listing_rejects_unknown_keys_or_truncation(self):
        cfg = configuration(Path("/"))
        op = FakeOperator(cfg, Path("/"))
        raw = {"Prefix": cfg["prefix"], "KeyCount": 0, "IsTruncated": False}
        for changes in ({"IsTruncated": True}, {"Contents": [{"Key": op.stop_key}]}, {"Prefix": "other/"},
                        {"CommonPrefixes": ["unexpected"]}):
            with self.subTest(changes=changes), patch.object(op, "aws", return_value={**raw, **changes}):
                with self.assertRaises(launch.Refused):
                    launch.Operator.listing(op, "control_operator", cfg["control_bucket"], cfg["prefix"], [])

    def test_aws_exclusion_matches_account_instance_and_purpose(self):
        cfg = configuration(Path("/"))
        cfg.update(aws_cli="/offline/aws", aws={"profile": "mock", "region": "us-test-1",
                   "account": "1" * 12, "instance": "i-11111111"})
        aws = cfg["aws"]
        op = FakeOperator(cfg, Path("/"))
        row = {"InstanceId": aws["instance"], "State": {"Name": "stopped"},
               "Tags": [{"Key": "Purpose", "Value": "temporary-native-baseline"}]}
        for change in ({}, {"State": {"Name": "running"}}, {"InstanceId": "i-22222222"}, {"Tags": []}):
            with self.subTest(change=change), patch.object(launch, "run_command", side_effect=[
                {"Account": aws["account"]}, {"Reservations": [
                    {"OwnerId": aws["account"], "Instances": [{**row, **change}]}]}]):
                if change:
                    with self.assertRaises(launch.Refused):
                        launch.Operator.aws_exclusion(op)
                else:
                    self.assertEqual(launch.Operator.aws_exclusion(op)["state"], "stopped")

    def test_lock_contention_and_unresolved_marker_refuse_before_evidence(self):
        with tempfile.TemporaryDirectory() as root:
            parent = Path(root).resolve()
            cfg = configuration(parent)
            lock = parent / "lock"
            lock.touch(mode=0o600)
            cfg.update(campaign_lock=str(lock), evidence_dir=str(parent / "run"))
            with patch.object(launch, "config", return_value=cfg), patch.object(launch, "read_credentials"):
                with lock.open("rb") as held:
                    fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    with self.assertRaises(BlockingIOError):
                        launch.execute(parent / "plan", parent / "creds")
                (parent / "lock.unresolved").touch()
                with self.assertRaises(launch.Refused):
                    launch.execute(parent / "plan", parent / "creds")
            self.assertFalse((parent / "run").exists())

    def test_mismatched_lease_policies_prevent_activation(self):
        cfg = configuration(Path("/"))
        creds: dict[str, Any] = {"management": "workers-bearer", "provisioning": "tokens-bearer",
                                 "registry": "registry-only", "coordinator": "mock"}
        expires = launch.iso(cfg["deadline_ms"] + 1_000_000)
        creds["scopes"] = {
            role: {"id": f"{i:032x}", "key": "mock", "expires_on": expires, "policies_sha256": "a" * 64}
            for i, role in enumerate(launch.SCOPES)
        }
        cfg["lease_policies"] = {role: {k: lease[k] for k in ("id", "policies_sha256")}
                                 for role, lease in creds["scopes"].items()}
        with tempfile.TemporaryDirectory() as root:
            path = Path(root).resolve() / "creds"
            path.touch(mode=0o600)
            path.write_bytes(launch.encode(creds))
            self.assertEqual(launch.read_credentials(path, cfg), creds)
            for key in ("management", "provisioning", "registry"):
                with self.subTest(missing=key), self.assertRaises(launch.Refused):
                    path.write_bytes(launch.encode({k: v for k, v in creds.items() if k != key}))
                    launch.read_credentials(path, cfg)
            for value in ("", creds["management"], creds["registry"]):
                with self.subTest(provisioning=value), self.assertRaises(launch.Refused):
                    path.write_bytes(launch.encode({**creds, "provisioning": value}))
                    launch.read_credentials(path, cfg)
            creds["scopes"]["door_control"]["policies_sha256"] = "b" * 64
            path.write_bytes(launch.encode(creds))
            with self.assertRaises(launch.Refused):
                launch.read_credentials(path, cfg)

    def test_profile_receipt_rejects_wrong_deadline_identity_and_fence(self):
        cfg = configuration(Path("/"))
        good = profile(cfg, True)
        self.assertTrue(launch.stop_confirmed(good, cfg))
        variants = [
            {"launch": None},
            {"launch": {**good["launch"], "deadline": cfg["deadline_ms"] - 1}},
            {"launch": {**good["launch"], "execution_id": "different"}},
            {"stop": {"confirmed": True, "receipt": {"execution_id": cfg["id"],
                      "publication_fenced": True, "fence": {"failed": ["unsettled"]}}}},
        ]
        for change in variants:
            with self.subTest(change=change):
                self.assertFalse(launch.stop_confirmed({**good, **change}, cfg))

    def test_delivery_loss_waits_for_durable_profile_receipt_without_manual_retry(self):
        cfg = configuration(Path("/"))
        op = FakeOperator(cfg, Path("/"))
        op.bridge = Mock()
        with patch.object(op, "receipt", side_effect=[
            OSError("ambiguous STOP"), profile(cfg, False), profile(cfg, True),
        ]) as receipt, patch.object(op, "retain"), patch.object(launch.time, "sleep"):
            doc = launch.Operator.stop_profile(op)
        self.assertTrue(launch.stop_confirmed(doc, cfg))
        self.assertEqual(sum(call.args == ("POST",) for call in receipt.call_args_list), 1)
        self.assertEqual(receipt.call_count, 3)

    def test_expired_profile_does_not_dispatch_stop(self):
        cfg = configuration(Path("/"))
        op = FakeOperator(cfg, Path("/"))
        op.bridge = Mock()
        with patch.object(op, "receipt") as receipt, patch.object(launch, "remaining", return_value=0):
            self.assertIsNone(launch.Operator.stop_profile(op))
        receipt.assert_not_called()

    def test_fallback_fence_uses_separate_control_writer(self):
        cfg = configuration(Path("/"))
        cfg["files"]["front_door"] = {"path": "/mock/axon-front-door"}
        op = FakeOperator(cfg, Path("/"))
        op.creds["scopes"] = {
            "result_reader": {"id": "read-id", "key": "read-key"},
            "control_operator": {"id": "control-id", "key": "control-key"},
        }
        with patch.object(op, "bench_command", return_value={
            "publication_fenced": True, "fence": {"failed": []},
        }) as command:
            launch.Operator.fallback_fence(op)
        role, args, env, timeout = command.call_args.args
        self.assertEqual((role, args[1:3], timeout), ("front_door", ["stop", "--json"], 45))
        self.assertEqual(env["AWS_ACCESS_KEY_ID"], "read-id")
        self.assertEqual(env["CONTROL_AWS_ACCESS_KEY_ID"], "control-id")
        self.assertEqual(env["CONTROL_BUCKET"], cfg["control_bucket"])

    def test_guest_bootstrap_validates_the_bytes_it_executes(self):
        with tempfile.TemporaryDirectory() as root:
            guest = Path(root) / "guest.py"
            guest.write_text("import sys\nprint(sys.argv[1], sys.stdin.read())\n")
            digest = launch.sha(guest)
            args = [sys.executable, "-I", "-B", "-c", launch.GUEST_BOOTSTRAP, str(guest), digest, "--guest-exec"]
            proof = subprocess.run(args, input="offline", capture_output=True, text=True, check=True)
            self.assertEqual(proof.stdout, "--guest-exec offline\n")
            guest.write_text("raise SystemExit(99)\n")
            refused = subprocess.run(args, input="offline", capture_output=True, text=True, check=False)
            self.assertEqual(refused.returncode, 2)
            self.assertEqual(refused.stdout, "")

    def test_guest_benchmark_payload_contains_only_required_credentials(self):
        with tempfile.TemporaryDirectory() as root:
            cfg = configuration(Path(root))
            cfg["guest"] = {"ssh": "/test/ssh", "config": "/test/config", "host": "offline",
                            "python": "/test/python", "launcher": "/test/launcher"}
            creds = {"management": "management-token", "registry": "registry-secret",
                     "provisioning": "provisioning-token",
                     "coordinator": "coordinator-secret", "leaf": "leaf-secret",
                     "scopes": {r: {"id": f"{r}-id", "key": f"{r}-key"} for r in launch.SCOPES}}
            op = launch.Operator(cfg, creds, Path(root), time.monotonic() + 800, Path(root) / "lock")
            with patch.object(launch, "run_command") as command:
                op.benchmark()
            argv, env, _ = command.call_args.args
            self.assertEqual(shlex.split(argv[-1])[-2], launch.sha(Path(launch.__file__)))
            self.assertNotIn("CLOUDFLARE_API_TOKEN", env)
            payload = launch.decode(command.call_args.kwargs["payload"])
            self.assertEqual(payload["digest"], cfg["files"]["benchmark"]["sha256"])
            self.assertEqual(payload["env"]["AWS_SECRET_ACCESS_KEY"], "fixture_reader-key")
            self.assertEqual(payload["env"]["BENCH_OUTPUT_SECRET_ACCESS_KEY"], "result_reader-key")
            self.assertEqual(payload["env"]["COORDINATOR_SECRET"], "coordinator-secret")
            self.assertEqual(payload["env"]["LEAF_SHARED_SECRET"], "unused-pinned-w2")
            for secret in ("management-token", "provisioning-token", "registry-secret", "leaf-secret", "w1_reader-key",
                           "control_operator-key", "door_control-key", "door_fixture-key", "door_exchange-key"):
                self.assertNotIn(secret, " ".join(argv))
                self.assertNotIn(secret, env.values())
                self.assertNotIn(secret.encode(), command.call_args.kwargs["payload"])

    def test_benchmark_argv_pinned_schedule_and_private_paths(self):
        with tempfile.TemporaryDirectory() as root:
            cfg = configuration(Path(root))
            creds = {"management": "offline", "coordinator": "offline", "leaf": "offline",
                     "scopes": {role: {"id": "offline", "key": "offline"} for role in launch.SCOPES}}
            op = launch.Operator(cfg, creds, Path(root), time.monotonic() + 800, Path(root) / "lock")
            with patch.object(op, "bench_command") as command:
                op.benchmark()
            role, argv, _, deadline = command.call_args.args
            self.assertEqual(role, "benchmark")
            for name, val in (("--concurrency", "1"), ("--reps", "0"), ("--workloads", "W2"),
                              ("--fixture-sha256", "d" * 64), ("--pinned-w2-execution-id", cfg["id"]),
                              ("--json", str(Path(root) / "score.json"))):
                self.assertEqual(argv[argv.index(name) + 1], val)
            self.assertGreater(deadline, 0)
            self.assertNotIn("--metrics", argv)


LINUX = sys.platform.startswith("linux")
USAGE = {"benchmark": "echo 'Usage: axon-dist-bench run [OPTIONS]'",
         "front_door": "echo 'Usage: axon-front-door stop [OPTIONS]'"}


KERNEL_MOUNTINFO = (
    '23 29 0:21 / /sys rw,nosuid,nodev,noexec,relatime shared:7 - sysfs sysfs rw\n'
    '24 29 0:22 / /proc rw,nosuid,nodev,noexec,relatime shared:13 - proc proc rw\n'
    '25 29 0:5 / /dev rw,nosuid,relatime shared:2 - devtmpfs udev rw,size=1982736k,nr_inodes=495684,mode=755,inode64\n'
    '26 25 0:23 / /dev/pts rw,nosuid,noexec,relatime shared:3 - devpts devpts rw,gid=5,mode=620,ptmxmode=000\n'
    '27 29 0:24 / /run rw,nosuid,nodev,noexec,relatime shared:5 - tmpfs tmpfs rw,size=400440k,mode=755,inode64\n'
    '28 23 0:25 / /sys/firmware/efi/efivars rw,nosuid,nodev,noexec,relatime shared:8 - efivarfs efivarfs rw\n'
    '29 1 253:1 / / rw,relatime shared:1 - ext4 /dev/vda1 rw,discard,errors=remount-ro,commit=30\n'
    '30 23 0:6 / /sys/kernel/security rw,nosuid,nodev,noexec,relatime shared:9 - securityfs securityfs rw\n'
    '31 25 0:26 / /dev/shm rw,nosuid,nodev shared:4 - tmpfs tmpfs rw,inode64\n'
    '32 27 0:27 / /run/lock rw,nosuid,nodev,noexec,relatime shared:6 - tmpfs tmpfs rw,size=5120k,inode64\n'
    '33 23 0:28 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime shared:10 - cgroup2 cgroup2 rw,nsdelegate,memory_recursiveprot\n'  # noqa: E501
    '34 23 0:29 / /sys/fs/pstore rw,nosuid,nodev,noexec,relatime shared:11 - pstore pstore rw\n'
    '35 23 0:30 / /sys/fs/bpf rw,nosuid,nodev,noexec,relatime shared:12 - bpf bpf rw,mode=700\n'
    '36 24 0:31 / /proc/sys/fs/binfmt_misc rw,relatime shared:14 - autofs systemd-1 rw,fd=32,pgrp=1,timeout=0,minproto=5,maxproto=5,direct,pipe_ino=3138\n'  # noqa: E501
    '37 25 0:19 / /dev/mqueue rw,nosuid,nodev,noexec,relatime shared:15 - mqueue mqueue rw\n'
    '38 25 0:32 / /dev/hugepages rw,nosuid,nodev,relatime shared:16 - hugetlbfs hugetlbfs rw,pagesize=2M\n'
    '39 23 0:7 / /sys/kernel/debug rw,nosuid,nodev,noexec,relatime shared:17 - debugfs debugfs rw\n'
    '40 23 0:12 / /sys/kernel/tracing rw,nosuid,nodev,noexec,relatime shared:18 - tracefs tracefs rw\n'
    '41 23 0:33 / /sys/fs/fuse/connections rw,nosuid,nodev,noexec,relatime shared:19 - fusectl fusectl rw\n'
    '42 23 0:20 / /sys/kernel/config rw,nosuid,nodev,noexec,relatime shared:20 - configfs configfs rw\n'
    '44 29 259:0 / /boot rw,relatime shared:30 - ext4 /dev/vda16 rw\n'
    '46 44 253:15 / /boot/efi rw,relatime shared:46 - vfat /dev/vda15 rw,fmask=0077,dmask=0077,codepage=437,iocharset=iso8859-1,shortname=mixed,errors=remount-ro\n'  # noqa: E501
    '48 36 0:34 / /proc/sys/fs/binfmt_misc rw,nosuid,nodev,noexec,relatime shared:48 - binfmt_misc binfmt_misc rw\n'
    '268 27 0:44 / /run/user/501 rw,nosuid,nodev,relatime shared:270 - tmpfs tmpfs rw,size=400436k,nr_inodes=100109,mode=700,uid=501,gid=1000,inode64\n'  # noqa: E501
    '286 29 253:17 / /mnt/lima-m3-1g-spill-140958b rw,relatime shared:353 - ext4 /dev/vdb1 rw'
)

KERNEL_FDINFO = (
    'pos:\t0\n'
    'flags:\t0100000\n'
    'mnt_id:\t29\n'
    'ino:\t263696\n'
)


def offline_creds() -> dict[str, Any]:
    return {"management": "offline", "coordinator": "offline", "leaf": "offline",
            "scopes": {role: {"id": "offline", "key": "offline"} for role in launch.SCOPES}}


def staged_guest(root: Path) -> dict[str, Any]:
    # Host and guest copies hold the same bytes at different paths. The retained binaries are shell stand-ins
    # whose help prints the real usage prefix, so the help probe runs through the same descriptor path.
    cfg = configuration(root)
    cfg["files"] = {}
    run_parent = root / "spill" / "tmp"
    run_parent.mkdir(parents=True, mode=0o700)
    cfg["guest"] = {"ssh": "/test/ssh", "config": "/test/config", "host": "offline",
                    "python": "/test/python", "launcher": "/test/launcher", "inputs": {},
                    "run_dir": str(run_parent / "w2"), "min_free_bytes": launch.GUEST_MIN_FREE}
    for role in launch.GUEST_INPUT_ROLES:
        host, guest = root / "host" / role, root / "guest" / role
        host.parent.mkdir(parents=True, exist_ok=True)
        guest.parent.mkdir(parents=True, exist_ok=True)
        if role in launch.GUEST_EXECUTABLE_ROLES:
            body = f"#!/bin/sh\n{USAGE[role]}\nexit 0\n".encode()
        else:
            body = f"{role} bytes".encode()
        host.write_bytes(body)
        guest.write_bytes(body)
        guest.chmod(0o755 if role in launch.GUEST_EXECUTABLE_ROLES else 0o644)
        cfg["files"][role] = {"path": str(host), "sha256": launch.sha(host)}
        cfg["guest"]["inputs"][role] = str(guest)
    return cfg


@contextlib.contextmanager
def host_mounts(root: Path, *, spill_devid="8:17", spill_fstype="ext4", spill_root="/", extra=(),
                root_options="rw,relatime", free=1 << 40, links=None, root_devid="8:1"):
    # Fake mount table and sysfs. Like the real Lima guest, vda and vdb are virtio disks with empty slaves and holders
    # directories; their partitions are the mounted devices. Extra links map devids to test-specific sysfs targets.
    table = root / "mountinfo"
    lines = [f"29 1 {root_devid} / / {root_options} shared:1 - ext4 /dev/vda1 rw",
             f"286 29 {spill_devid} {spill_root} {root / 'spill'} rw,relatime - {spill_fstype} /dev/vdb1 rw", *extra]
    table.write_text("\n".join(lines) + "\n")
    sys_block = root / "sys"
    partitions = {}
    for disk, devid, virtio in (("vda", "8:1", "virtio0"), ("vdb", "8:17", "virtio5")):
        disk_dir = sys_block / "devices" / "pci0000:00" / "0000:00:02.0" / virtio / "block" / disk
        part = disk_dir / f"{disk}1"
        part.mkdir(parents=True, exist_ok=True)
        (part / "partition").write_text("1\n")
        (disk_dir / "slaves").mkdir(exist_ok=True)
        (disk_dir / "holders").mkdir(exist_ok=True)
        (part / "holders").mkdir(exist_ok=True)
        partitions[devid] = part
    for devid, target in {**partitions, **(links or {})}.items():
        link = sys_block / devid
        if link.is_symlink() or link.exists():
            link.unlink()
        link.symlink_to(target)
    def topmost_identity(fd):
        # Kernel view: the topmost mount on the path is the one an open descriptor lives on. Read from the table
        # file directly, so tests that patch launch.mount_snapshot do not change what the kernel reports.
        real = os.readlink(f"/proc/self/fd/{fd}")
        best = None
        for row in launch.parse_mountinfo(table.read_text(encoding="utf-8")):
            if real == row["mount"] or real.startswith(row["mount"].rstrip("/") + "/"):
                if best is None or len(row["mount"]) >= len(best["mount"]):
                    best = row
        major, minor = (int(part) for part in best["devid"].split(":"))
        return best["id"], (major, minor)

    with patch.object(launch, "MOUNTINFO", str(table)), patch.object(launch, "SYS_BLOCK", str(sys_block)), \
            patch.object(launch, "fd_mount_identity", side_effect=topmost_identity), \
            patch.object(launch.os, "statvfs", return_value=SimpleNamespace(f_bavail=free, f_frsize=1)):
        yield


def backing_of(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        return launch.verify_dedicated_backing(fd, str(path), launch.mount_snapshot())
    finally:
        os.close(fd)


def exec_mount_of(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        return launch.verify_exec_mount(fd, launch.mount_snapshot())
    finally:
        os.close(fd)


def request_for(cfg):
    # The guest preflight request exactly as the operator sends it, built from the staged configuration.
    return {"run_dir": cfg["guest"]["run_dir"], "min_free_bytes": cfg["guest"]["min_free_bytes"],
            "inputs": {role: {"path": cfg["guest"]["inputs"][role], "sha256": cfg["files"][role]["sha256"]}
                       for role in launch.GUEST_INPUT_ROLES}}


def guest_prepare_transport(args, env, timeout=None, capture=True, payload=None):
    return launch.prepare_guest(launch.decode(payload))


def receipt_frames(mangle=None):
    # Simulates the pinned route. Output produced before a guest failure is still delivered, as on a real pipe.
    def transport(args, env, timeout, payload, limit):
        return _frames(mangle, launch.decode(payload))
    return transport


@contextlib.contextmanager
def _frames(mangle, request):
    buffer, error = io.BytesIO(), None
    try:
        launch.read_guest_stream(request, buffer)
    except Exception as exc:
        error = exc
    data = buffer.getvalue()
    if mangle is not None:
        data = mangle(data)
    stream = io.BytesIO(data)
    yield launch.FrameReader(stream.read)
    if error is not None:
        raise launch.Refused("command failed")


def prepared(root: Path):
    # Runs the real preflight inside the fake dedicated mount and returns the config and the operator.
    cfg = staged_guest(root)
    evidence = root / "evidence"
    evidence.mkdir(exist_ok=True)
    op = launch.Operator(cfg, offline_creds(), evidence, time.monotonic() + 800, root / "lock")
    with host_mounts(root), patch.object(launch, "run_command", side_effect=guest_prepare_transport):
        op.anchor = op.guest_prepare()["anchor"]
    return cfg, op


def dead_pid() -> int:
    child = subprocess.Popen(["true"])
    child.wait()
    return child.pid


def read_frames(op):
    buffer = io.BytesIO()
    launch.read_guest_stream({"anchor": op.anchor, "files": launch.GUEST_RECEIPTS,
                              "execution_id": op.cfg["id"]}, buffer)
    frames = launch.FrameReader(io.BytesIO(buffer.getvalue()).read)
    out = []
    while True:
        header, data = frames.frame()
        out.append((header, data))
        if header["name"] == launch.GUEST_SCORE_MD or (header["name"] == launch.GUEST_META
                                                        and not header.get("meta", {}).get("final")):
            break
    return out


class GuestLocalContract(unittest.TestCase):
    def test_shared_path_contract_is_unchanged_without_guest_inputs(self):
        with tempfile.TemporaryDirectory() as root:
            cfg = configuration(Path(root).resolve())
            cfg["guest"] = {"ssh": "/test/ssh", "config": "/test/config", "host": "offline",
                            "python": "/test/python", "launcher": "/test/launcher"}
            launch.validate_guest_local(cfg["guest"])
            self.assertFalse(launch.guest_local(cfg))
            op = launch.Operator(cfg, offline_creds(), Path(root), time.monotonic() + 800, Path(root) / "lock")
            self.assertEqual(op.input_path("benchmark"), cfg["files"]["benchmark"]["path"])
            self.assertEqual(op.out_dir(), op.dir)

    def test_guest_local_contract_is_all_or_nothing_canonical_and_floored(self):
        with tempfile.TemporaryDirectory() as root:
            base = staged_guest(Path(root).resolve())["guest"]
            cases = {
                "missing run_dir": {k: v for k, v in base.items() if k != "run_dir"},
                "missing reserve": {k: v for k, v in base.items() if k != "min_free_bytes"},
                "missing role": {**base, "inputs": {k: v for k, v in base["inputs"].items() if k != "pricing"}},
                "extra role": {**base, "inputs": {**base["inputs"], "bridge": "/guest/bridge"}},
                "relative input": {**base, "inputs": {**base["inputs"], "dataset": "guest/dataset"}},
                "dotdot input": {**base, "inputs": {**base["inputs"], "dataset": "/guest/../dataset"}},
                "trailing slash run": {**base, "run_dir": base["run_dir"] + "/"},
                "below spill plus reserve": {**base, "min_free_bytes": launch.GUEST_MIN_FREE - 1},
            }
            for name, guest in cases.items():
                with self.subTest(name=name), self.assertRaises(launch.Refused):
                    launch.validate_guest_local(guest)
            launch.validate_guest_local(base)
            self.assertEqual(launch.ENGINE_SPILL_BYTES, 4 << 30)

    def test_real_kernel_mountinfo_parses_with_optional_tags_and_superblock_fields(self):
        rows = launch.parse_mountinfo(KERNEL_MOUNTINFO)
        self.assertEqual(len(rows), len(KERNEL_MOUNTINFO.splitlines()))
        spill = next(row for row in rows if row["mount"] == "/mnt/lima-m3-1g-spill-140958b")
        self.assertEqual((spill["id"], spill["parent"], spill["devid"], spill["fstype"], spill["source"]),
                         (286, 29, "253:17", "ext4", "/dev/vdb1"))
        self.assertIn("rw", spill["options"])
        self.assertEqual([row["order"] for row in rows], list(range(len(rows))))

    def test_mountinfo_rows_missing_mandatory_shape_refuse(self):
        base = "286 29 253:17 / /mnt/scratch rw,relatime - ext4 /dev/vdb1 rw"
        cases = {
            "missing superblock options": "286 29 253:17 / /mnt/scratch rw,relatime - ext4 /dev/vdb1",
            "nonnumeric parent id": "286 x 253:17 / /mnt/scratch rw,relatime - ext4 /dev/vdb1 rw",
            "missing separator": "286 29 253:17 / /mnt/scratch rw,relatime ext4 /dev/vdb1 rw",
            "relative mount point": "286 29 253:17 / mnt/scratch rw,relatime - ext4 /dev/vdb1 rw",
            "malformed device": "286 29 vdb1 / /mnt/scratch rw,relatime - ext4 /dev/vdb1 rw",
            "relative root": "286 29 253:17 x /mnt/scratch rw,relatime - ext4 /dev/vdb1 rw",
            "too few leading fields": "286 29 253:17 / /mnt/scratch - ext4 /dev/vdb1 rw",
            "options field absent": "286 29 253:17 / /mnt/scratch - ext4 /dev/vdb1 rw",
        }
        self.assertEqual(launch.parse_mountinfo(base)[0]["id"], 286)
        for name, line in cases.items():
            with self.subTest(case=name), self.assertRaises(launch.Refused):
                launch.parse_mountinfo(line)

    def test_optional_tag_fields_between_options_and_separator_are_accepted(self):
        line = ("300 29 253:17 / /mnt/scratch rw,relatime shared:353 master:4 propagate_from:3 unbindable"
                " - ext4 /dev/vdb1 rw")
        row = launch.parse_mountinfo(line)[0]
        self.assertEqual((row["id"], row["devid"], row["fstype"]), (300, "253:17", "ext4"))

    def test_real_kernel_fdinfo_yields_the_mount_identity(self):
        self.assertEqual(launch.parse_mnt_id(KERNEL_FDINFO), 29)

    def test_fdinfo_key_count_is_checked_before_any_value(self):
        cases = {
            "valid id followed by an empty duplicate": "mnt_id:\t29\nmnt_id:\t\n",
            "valid id followed by an equal duplicate": "mnt_id:\t29\nmnt_id:\t29\n",
            "empty identity alone": "mnt_id:\t\n",
            "non-digit identity": "mnt_id:\t29x\n",
            "missing identity": "pos:\t0\nflags:\t0\n",
        }
        for name, text in cases.items():
            with self.subTest(case=name), self.assertRaises(launch.Refused):
                launch.parse_mnt_id(text)
        self.assertEqual(launch.parse_mnt_id("mnt_idx:\t5\nmnt_id:\t29\n"), 29)

    def test_malformed_mount_table_row_refuses(self):
        with self.assertRaises(launch.Refused):
            launch.parse_mountinfo("not a mount row\n")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_backing_accepts_exact_direct_virtio_disks(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            with host_mounts(root_path):
                evidence = backing_of(root_path / "spill")
            self.assertEqual((evidence["disk"], evidence["root_disk"], evidence["devid"]), ("vdb", "vda", "8:17"))

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_backing_rejects_each_shared_or_unprovable_condition(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            foreign = root_path / "other"
            cases = {
                "bind of a subtree": {"spill_root": "/tmp"},
                "same direct disk for root and scratch": {"spill_devid": "8:1"},
                "device mounted elsewhere": {"extra": [f"300 29 8:17 / {foreign} rw - ext4 /dev/vdb1 rw"]},
                "not ext4": {"spill_fstype": "vfat"},
                "unreadable backing entry": {"spill_devid": "8:99"},
            }
            for name, kwargs in cases.items():
                with self.subTest(case=name), host_mounts(root_path, **kwargs):
                    with self.assertRaises(launch.Refused):
                        backing_of(root_path / "spill")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_stacked_equal_mount_paths_validate_the_visible_mount_not_the_hidden_one(self):
        # Scratch on vdb is hidden under a root-backed bind mounted at the same path. Path lookup would see vdb first;
        # the descriptor's own mount is the root-backed one, so admission must refuse.
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            overmount = f"300 29 8:1 / {root_path / 'spill'} rw,relatime - ext4 /dev/vda1 rw"
            with host_mounts(root_path, extra=[overmount]), self.assertRaises(launch.Refused):
                backing_of(root_path / "spill")
            with host_mounts(root_path):
                self.assertEqual(backing_of(root_path / "spill")["disk"], "vdb")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_two_partitions_on_the_same_disk_share_backing(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            part2 = root_path / "sys" / "devices" / "pci0000:00" / "0000:00:02.0" / "virtio0" / "block" / "vda" / "vda2"
            part2.mkdir(parents=True)
            (part2 / "partition").write_text("2\n")
            with host_mounts(root_path, spill_devid="8:2", links={"8:2": part2}), self.assertRaises(launch.Refused):
                backing_of(root_path / "spill")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_duplicate_mount_identity_in_the_table_refuses(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            with host_mounts(root_path, extra=["29 1 8:17 / /elsewhere rw - ext4 /dev/vdb1 rw"]), \
                    self.assertRaises(launch.Refused):
                backing_of(root_path / "spill")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_scratch_on_a_thin_volume_is_refused(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            thin = root_path / "sys" / "devices" / "virtual" / "block" / "dm-1"
            (thin / "dm").mkdir(parents=True)
            with host_mounts(root_path, spill_devid="8:51", links={"8:51": thin}):
                with self.assertRaises(launch.Refused):
                    backing_of(root_path / "spill")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_two_thin_volumes_sharing_one_pool_are_refused_even_though_names_differ(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            thin = root_path / "sys" / "devices" / "virtual" / "block" / "dm-1"
            scratch = root_path / "sys" / "devices" / "virtual" / "block" / "dm-2"
            pool = root_path / "sys" / "devices" / "virtual" / "block" / "dm-3"
            for layer in (thin, scratch, pool):
                (layer / "dm").mkdir(parents=True)
            (thin / "slaves" / "dm-3").mkdir(parents=True)
            (scratch / "slaves" / "dm-3").mkdir(parents=True)
            with host_mounts(root_path, spill_devid="8:52", root_devid="8:50",
                             links={"8:50": thin, "8:52": scratch}):
                with self.assertRaises(launch.Refused):
                    backing_of(root_path / "spill")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_holders_on_a_direct_disk_refuse_the_backing(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            (root_path / "spill").mkdir()
            with host_mounts(root_path):
                holder = (root_path / "sys" / "devices" / "pci0000:00" / "0000:00:02.0" / "virtio5"
                          / "block" / "vdb" / "holders" / "dm-9")
                holder.mkdir(parents=True)
                with self.assertRaises(launch.Refused):
                    backing_of(root_path / "spill")

    @unittest.skipUnless(LINUX, "descriptor mount identity needs /proc (Linux guest)")
    def test_noexec_mount_refuses_execution(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            target = root_path / "anything"
            target.write_bytes(b"x")
            with host_mounts(root_path, root_options="rw,relatime,noexec"):
                with self.assertRaises(launch.Refused):
                    exec_mount_of(target)
            with host_mounts(root_path):
                self.assertEqual(exec_mount_of(target), "/")

    def test_frame_reader_rejects_truncation_trailing_bytes_and_long_headers(self):
        good = io.BytesIO(launch.encode({"name": "a", "state": "present", "size": 3,
                                         "sha256": hashlib.sha256(b"abc").hexdigest()}) + b"\nabc")
        reader = launch.FrameReader(good.read)
        header, data = reader.frame()
        self.assertEqual((header["name"], data), ("a", b"abc"))
        reader.expect_eof()
        short = launch.FrameReader(io.BytesIO(launch.encode({"name": "a", "state": "present", "size": 3,
                                                              "sha256": "0" * 64}) + b"\nab").read)
        with self.assertRaises(launch.Refused):
            short.frame()
        trailing = launch.FrameReader(io.BytesIO(b"x").read)
        with self.assertRaises(launch.Refused):
            trailing.expect_eof()
        long_header = launch.FrameReader(io.BytesIO(b"x" * 5000).read)
        with self.assertRaises(launch.Refused):
            long_header.frame()

    def test_guest_benchmark_binds_its_three_inputs_and_uses_guest_paths_only(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            op = launch.Operator(cfg, offline_creds(), root_path / "evidence",
                                 time.monotonic() + 800, root_path / "lock")
            (root_path / "evidence").mkdir()
            op.anchor = {"run_dir": cfg["guest"]["run_dir"]}
            with patch.object(op, "bench_command") as command:
                op.benchmark()
            role, argv, env, _ = command.call_args.args
            self.assertEqual(role, "benchmark")
            self.assertEqual(argv[0], cfg["guest"]["inputs"]["benchmark"])
            dataset, pricing = argv.index("--dataset") + 1, argv.index("--pricing") + 1
            self.assertEqual(argv[dataset], cfg["guest"]["inputs"]["dataset"])
            self.assertEqual(argv[pricing], cfg["guest"]["inputs"]["pricing"])
            self.assertEqual(command.call_args.kwargs["bind"], {0: "benchmark", dataset: "dataset", pricing: "pricing"})
            self.assertEqual(argv[argv.index("--json") + 1], cfg["guest"]["run_dir"] + "/score.json")
            self.assertEqual(env["TMPDIR"], cfg["guest"]["run_dir"])
            host = str(root_path / "host")
            self.assertFalse(any(host in str(value) for value in [*argv, *env.values()]))


    def test_mountinfo_rows_without_a_leading_ro_or_rw_option_refuse(self):
        shifted = {
            "missing options, optional tag in the options slot":
                "286 29 253:17 / /mnt/scratch shared:353 - ext4 /dev/vdb1 rw",
            "ambiguous ro and rw": "286 29 253:17 / /mnt/scratch rw,ro - ext4 /dev/vdb1 rw",
            "options not leading with ro or rw": "286 29 253:17 / /mnt/scratch relatime,rw - ext4 /dev/vdb1 rw",
        }
        for name, line in shifted.items():
            with self.subTest(case=name), self.assertRaises(launch.Refused):
                launch.parse_mountinfo(line)

    def test_retained_kernel_fixture_with_the_scratch_options_stripped_refuses(self):
        # Mutates the exact retained scratch row by removing its ro/rw token, so the shared:353 tag would shift into
        # the options slot. The unmodified fixture still parses (see the positive fixture test).
        original = "286 29 253:17 / /mnt/lima-m3-1g-spill-140958b rw,relatime shared:353 - ext4 /dev/vdb1 rw"
        self.assertEqual(KERNEL_MOUNTINFO.count(original), 1)
        mutated = KERNEL_MOUNTINFO.replace(original, original.replace("rw,relatime ", "", 1))
        with self.assertRaises(launch.Refused):
            launch.parse_mountinfo(mutated)
        scratch = next(row for row in launch.parse_mountinfo(KERNEL_MOUNTINFO)
                       if row["mount"] == "/mnt/lima-m3-1g-spill-140958b")
        self.assertEqual(scratch["id"], 286)


@unittest.skipUnless(LINUX, "descriptor execution and help probes need /proc (Linux guest)")
class GuestPreflight(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()

    def tearDown(self):
        self.tmp.cleanup()

    def test_fresh_private_run_directory_is_anchored_and_probes_both_binaries(self):
        cfg, op = prepared(self.root)
        run = Path(cfg["guest"]["run_dir"])
        self.assertEqual(stat.S_IMODE(run.stat().st_mode), 0o700)
        with host_mounts(self.root):
            self.assertEqual(launch.anchor_of(str(run)), op.anchor)

    def test_preflight_drift_refuses_before_any_mutation(self):
        cases = ("guest hash", "guest missing", "guest symlink", "benchmark not executable",
                 "front door not executable", "host pin", "run dir exists", "scratch floor", "non-ext4",
                 "shared backing bind", "group-writable parent", "symlinked ancestor", "help drift")
        for case in cases:
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                cfg = staged_guest(root)
                guest_paths = cfg["guest"]["inputs"]
                evidence = root / "evidence"
                evidence.mkdir()
                op = launch.Operator(cfg, offline_creds(), evidence, time.monotonic() + 800, root / "lock")
                free, host_kwargs = 1 << 40, {}
                run_parent = root / "spill" / "tmp"
                if case == "guest hash":
                    Path(guest_paths["pricing"]).write_bytes(b"different bytes")
                elif case == "guest missing":
                    Path(guest_paths["pricing"]).unlink()
                elif case == "guest symlink":
                    target = root / "elsewhere"
                    target.write_bytes(b"dataset bytes")
                    Path(guest_paths["dataset"]).unlink()
                    Path(guest_paths["dataset"]).symlink_to(target)
                elif case == "benchmark not executable":
                    Path(guest_paths["benchmark"]).chmod(0o644)
                elif case == "front door not executable":
                    Path(guest_paths["front_door"]).chmod(0o644)
                elif case == "host pin":
                    cfg["files"]["front_door"]["sha256"] = "0" * 64
                elif case == "run dir exists":
                    (run_parent / "w2").mkdir(mode=0o700)
                elif case == "scratch floor":
                    free = launch.GUEST_MIN_FREE - 1
                elif case == "non-ext4":
                    host_kwargs = {"spill_fstype": "vfat"}
                elif case == "shared backing bind":
                    host_kwargs = {"spill_devid": "8:1"}
                elif case == "group-writable parent":
                    run_parent.chmod(0o770)
                elif case == "symlinked ancestor":
                    (root / "alias").symlink_to(run_parent)
                    cfg["guest"]["run_dir"] = str(root / "alias" / "w2")
                elif case == "help drift":
                    Path(guest_paths["benchmark"]).write_text("#!/bin/sh\necho 'something else'\nexit 0\n")
                    Path(guest_paths["benchmark"]).chmod(0o755)
                    cfg["files"]["benchmark"]["sha256"] = launch.sha(Path(guest_paths["benchmark"]))
                with host_mounts(root, free=free, **host_kwargs), \
                        patch.object(launch, "run_command", side_effect=guest_prepare_transport), \
                        self.assertRaises(launch.Refused):
                    op.guest_prepare()
                self.assertFalse((run_parent / "w2" / "guest-finality.json").exists())
                if case not in ("run dir exists", "group-writable parent"):
                    self.assertFalse((run_parent / "w2").exists())

    def test_replaced_run_directory_fails_identity_revalidation(self):
        cfg, op = prepared(self.root)
        run = Path(cfg["guest"]["run_dir"])
        os.rename(run, run.parent / "moved")
        run.mkdir(mode=0o700)
        with host_mounts(self.root), self.assertRaises(launch.Refused):
            launch.open_run(op.anchor)

    def test_run_parent_replaced_by_symlink_is_not_traversed(self):
        cfg, op = prepared(self.root)
        run_parent = self.root / "spill" / "tmp"
        elsewhere = self.root / "elsewhere"
        (elsewhere / "w2").mkdir(parents=True, mode=0o700)
        os.rename(run_parent, self.root / "spill" / "moved")
        run_parent.symlink_to(elsewhere)
        with host_mounts(self.root), self.assertRaises(launch.Refused):
            launch.open_run(op.anchor)

    def test_bound_inputs_are_reverified_and_invoked_through_descriptors(self):
        cfg, op = prepared(self.root)
        script = self.root / "guest" / "echo-arg"
        script.write_text('#!/bin/sh\nprintf \'{"arg":"%s"}\' "$1"\n')
        script.chmod(0o700)
        dataset = cfg["guest"]["inputs"]["dataset"]
        request = {"argv": [str(script), dataset], "env": {"PATH": "/usr/bin:/bin"}, "timeout": 5,
                   "capture": True,
                   "bind": {"0": {"path": str(script), "sha256": launch.sha(script)},
                            "1": {"path": dataset, "sha256": cfg["files"]["dataset"]["sha256"]}}}
        with host_mounts(self.root):
            self.assertTrue(launch.exec_guest(dict(request))["arg"].startswith("/proc/self/fd/"))
            Path(dataset).write_bytes(b"swapped")
            with self.assertRaises(launch.Refused):
                launch.exec_guest(dict(request))

    def test_bound_executable_keeps_the_retained_program_name(self):
        # Shebang scripts get their path rewritten by the kernel, so the stand-in is an ELF copy of sh, which honors
        # argv[0] the way the retained benchmark's clap parser does.
        (self.root / "guest").mkdir(exist_ok=True)
        binary = self.root / "guest" / "axon-dist-bench"
        shutil.copy2("/bin/sh", binary)
        binary.chmod(0o700)
        request = {"argv": [str(binary), "-c", "printf '{\"argv0\":\"%s\"}' \"$0\""],
                   "env": {"PATH": "/usr/bin:/bin"}, "timeout": 5, "capture": True,
                   "bind": {"0": {"path": str(binary), "sha256": launch.sha(binary)}}}
        with host_mounts(self.root):
            self.assertEqual(launch.exec_guest(request), {"argv0": str(binary)})

    def test_second_view_of_the_scratch_device_added_after_admission_is_refused(self):
        # A new mount of the same scratch device appears outside the parent's ancestor chain between the two reads.
        # Topology comparison alone would pass; the device-uniqueness rule must refuse.
        request = request_for(staged_guest(self.root))
        with host_mounts(self.root):
            full = launch.parse_mountinfo((self.root / "mountinfo").read_text(encoding="utf-8"))
            second = launch.parse_mountinfo(
                f"301 29 8:17 / {self.root / 'second-view'} rw,relatime - ext4 /dev/vdb1 rw")
            with patch.object(launch, "mount_snapshot", side_effect=[full, full + second]), \
                    self.assertRaises(launch.Refused):
                launch.prepare_guest(request)

    def test_admission_reads_the_mount_table_once_then_revalidates_once(self):
        real_snapshot = launch.mount_snapshot
        calls = []

        def counting():
            calls.append(True)
            return real_snapshot()

        with host_mounts(self.root), patch.object(launch, "mount_snapshot", side_effect=counting), \
                patch.object(launch, "run_command", side_effect=guest_prepare_transport):
            request = request_for(staged_guest(self.root))
            launch.prepare_guest(request)
        self.assertEqual(len(calls), 2)

    def test_scratch_vanishing_between_the_two_reads_is_refused(self):
        request = request_for(staged_guest(self.root))
        with host_mounts(self.root) as _:
            table = self.root / "mountinfo"
            full = launch.parse_mountinfo(table.read_text(encoding="utf-8"))
            gone = [row for row in full if row["mount"] != str(self.root / "spill")]
            with patch.object(launch, "mount_snapshot", side_effect=[full, gone]), \
                    self.assertRaises(launch.Refused):
                launch.prepare_guest(request)

    def test_alias_resolving_to_another_mount_is_refused(self):
        # The descriptor is on the hidden scratch mount (286) while the path's visible topmost mount is a root bind.
        overmount = f"300 29 8:1 / {self.root / 'spill'} rw,relatime - ext4 /dev/vda1 rw"
        with host_mounts(self.root, extra=[overmount]):
            with patch.object(launch, "fd_mount_identity", return_value=(286, (8, 17))), \
                    self.assertRaises(launch.Refused):
                launch.prepare_guest(request_for(staged_guest(self.root)))

    def test_new_directory_on_another_mount_is_refused_before_any_mutation(self):
        request = request_for(staged_guest(self.root))
        with host_mounts(self.root):
            inspect = launch.fd_mount_identity

            def other_mount(fd):
                if os.readlink(f"/proc/self/fd/{fd}").endswith("/w2"):
                    return 999, (8, 17)
                return inspect(fd)

            with patch.object(launch, "fd_mount_identity", side_effect=other_mount), \
                    patch.object(launch.os, "fchmod") as fchmod, self.assertRaises(launch.Refused):
                launch.prepare_guest(request)
            fchmod.assert_not_called()

    def test_new_directory_replaced_before_inspection_is_refused(self):
        request = request_for(staged_guest(self.root))
        real_stat = os.stat

        def replaced(path, *args, **kwargs):
            real = real_stat(path, *args, **kwargs)
            if path == "w2" and kwargs.get("dir_fd") is not None:
                return SimpleNamespace(st_mode=real.st_mode, st_dev=real.st_dev, st_ino=real.st_ino + 1)
            return real

        with host_mounts(self.root), patch.object(launch.os, "stat", side_effect=replaced), \
                self.assertRaises(launch.Refused):
            launch.prepare_guest(request)

    def test_run_directory_replacement_after_exec_lands_output_in_the_original_inode(self):
        cfg, op = prepared(self.root)
        run = Path(cfg["guest"]["run_dir"])
        writer = self.root / "guest" / "writer"
        writer.write_text('#!/bin/sh\nsleep 1\nprintf \'%s\' "$TMPDIR" > "$1/tmpdir.txt"\n'
                          'printf x > "$1/score.json"\n')
        writer.chmod(0o700)
        request = {"argv": [str(writer), str(run)], "env": {"PATH": "/usr/bin:/bin", "TMPDIR": str(run)},
                   "timeout": 10, "capture": False,
                   "bind": {"0": {"path": str(writer), "sha256": launch.sha(writer)}},
                   "anchor": op.anchor, "role": "benchmark", "execution_id": cfg["id"]}
        errors = []

        def run_exec():
            try:
                with host_mounts(self.root):
                    launch.exec_guest(request)
            except BaseException as error:
                errors.append(error)

        worker = threading.Thread(target=run_exec)
        with host_mounts(self.root):
            worker.start()
            time.sleep(0.3)
            os.rename(run, run.parent / "moved")
            run.mkdir(mode=0o700)
            worker.join()
        self.assertEqual(errors, [])
        moved = run.parent / "moved"
        self.assertEqual((moved / "score.json").read_text(), "x")
        self.assertTrue((moved / "tmpdir.txt").read_text().startswith("/proc/self/fd/"))
        self.assertFalse((run / "score.json").exists())
        with host_mounts(self.root), self.assertRaises(launch.Refused):
            launch.read_guest_stream({"anchor": op.anchor, "files": launch.GUEST_RECEIPTS,
                                      "execution_id": cfg["id"]}, io.BytesIO())

    def test_anchored_benchmark_records_quiesced_finality_on_success(self):
        cfg, op = prepared(self.root)
        script = self.root / "guest" / "benchmark-stub"
        script.write_text("#!/bin/sh\nsleep 30 &\nexit 0\n")
        script.chmod(0o700)
        request = {"argv": [str(script)], "env": {"PATH": "/usr/bin:/bin", "TMPDIR": cfg["guest"]["run_dir"]},
                   "capture": False, "timeout": 10,
                   "bind": {"0": {"path": str(script), "sha256": launch.sha(script)}},
                   "anchor": op.anchor, "role": "benchmark", "execution_id": cfg["id"]}
        with host_mounts(self.root):
            launch.exec_guest(request)
            finality = launch.get_json(Path(cfg["guest"]["run_dir"]) / "guest-finality.json")
            self.assertEqual(finality, {"role": "benchmark", "execution_id": cfg["id"], "timed_out": False,
                                        "quiesced": True, "returncode": 0})
            self.assertTrue(launch.guest_finality_final(finality, {"producer": "recorded", "group_alive": False},
                                                        cfg["id"]))

    def test_anchored_benchmark_timeout_records_unfinal_finality_and_kills_the_group(self):
        cfg, op = prepared(self.root)
        script = self.root / "guest" / "hang-stub"
        script.write_text("#!/bin/sh\nsleep 30\n")
        script.chmod(0o700)
        request = {"argv": [str(script)], "env": {"PATH": "/usr/bin:/bin", "TMPDIR": cfg["guest"]["run_dir"]},
                   "capture": False, "timeout": 1,
                   "bind": {"0": {"path": str(script), "sha256": launch.sha(script)}},
                   "anchor": op.anchor, "role": "benchmark", "execution_id": cfg["id"]}
        with host_mounts(self.root), self.assertRaises(launch.Refused):
            launch.exec_guest(request)
        finality = launch.get_json(Path(cfg["guest"]["run_dir"]) / "guest-finality.json")
        self.assertTrue(finality["timed_out"] and finality["quiesced"])
        self.assertFalse(launch.guest_finality_final(finality, {"producer": "recorded", "group_alive": False},
                                                     cfg["id"]))


@unittest.skipUnless(LINUX, "guest preflight needs /proc (Linux guest)")
class GuestReceipts(unittest.TestCase):
    def setUp(self):
        self.previous_umask = os.umask(0o022)
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()
        self.cfg, self.op = prepared(self.root)
        self.run_path = Path(self.cfg["guest"]["run_dir"])
        self.outside = self.root / "outside"
        self.outside.write_bytes(b"outside")

    def tearDown(self):
        self.tmp.cleanup()
        os.umask(self.previous_umask)

    def operator(self, name):
        evidence = self.root / name
        evidence.mkdir()
        op = launch.Operator(self.cfg, offline_creds(), evidence, time.monotonic() + 800, self.root / "lock")
        op.anchor = self.op.anchor
        return op, evidence

    def submission(self):
        (self.run_path / "score.json.submission.json").write_bytes(launch.encode(score(self.cfg)[1]))

    def finality(self, **overrides):
        record = {"role": "benchmark", "execution_id": self.cfg["id"], "timed_out": False,
                  "quiesced": True, "returncode": 0, **overrides}
        (self.run_path / "guest-finality.json").write_bytes(launch.encode(record))

    def producer(self):
        record = {"pgid": dead_pid(), "execution_id": self.cfg["id"]}
        (self.run_path / "guest-producer.json").write_bytes(launch.encode(record))

    def complete(self):
        self.submission()
        self.finality()
        self.producer()
        (self.run_path / "score.json").write_bytes(launch.encode(score(self.cfg)[0]))
        (self.run_path / "score.md").write_bytes(b"# score")

    def pull(self, op):
        with host_mounts(self.root), patch.object(launch, "guest_frames", side_effect=receipt_frames()):
            return op.pull_receipts()

    def test_frames_publish_in_priority_order_with_all_three_receipts(self):
        self.complete()
        op, evidence = self.operator("ok")
        result = self.pull(op)
        self.assertTrue(result["final"] and result["complete"])
        self.assertEqual(sorted(p.name for p in evidence.iterdir() if p.name != "guest-receipt-manifest.json"),
                         ["score.json", "score.json.submission.json", "score.md"])
        with host_mounts(self.root):
            names = [header["name"] for header, _ in read_frames(self.op)]
        self.assertEqual(names, [launch.GUEST_SUBMISSION, launch.GUEST_META, launch.GUEST_SCORE_JSON,
                                 launch.GUEST_SCORE_MD])

    def test_score_files_are_not_read_or_sent_unless_the_producer_is_final(self):
        self.submission()
        self.finality(timed_out=True, returncode=-9)
        (self.run_path / "score.json").write_bytes(b'{"partial":true}')
        (self.run_path / "score.md").write_bytes(b"partial")
        self.producer()
        spy_names = []
        real_read_at = launch.read_at

        def spy(dirfd, name, limit):
            spy_names.append(name)
            return real_read_at(dirfd, name, limit)

        with host_mounts(self.root), patch.object(launch, "read_at", side_effect=spy):
            buffer = io.BytesIO()
            launch.read_guest_stream({"anchor": self.op.anchor, "files": launch.GUEST_RECEIPTS,
                                      "execution_id": self.cfg["id"]}, buffer)
        self.assertNotIn(launch.GUEST_SCORE_JSON, spy_names)
        self.assertNotIn(launch.GUEST_SCORE_MD, spy_names)
        op, evidence = self.operator("nonfinal")
        result = self.pull(op)
        self.assertFalse(result["final"])
        self.assertFalse(result["complete"])
        self.assertTrue((evidence / "score.json.submission.json").exists())
        self.assertFalse((evidence / "score.json").exists())

    def test_bad_late_frame_keeps_a_valid_submission_and_is_unresolved(self):
        self.complete()
        op, evidence = self.operator("late")

        def corrupt_meta(data):
            return data.replace(b'"name":"guest-meta"', b'"name":"guest-meta" BROKEN', 1)

        with host_mounts(self.root), \
                patch.object(launch, "guest_frames", side_effect=receipt_frames(corrupt_meta)), \
                self.assertRaises((ValueError, launch.Refused)):
            op.pull_receipts()
        self.assertEqual((evidence / "score.json.submission.json").read_bytes(), launch.encode(score(self.cfg)[1]))
        self.assertFalse((evidence / "score.json").exists())

    def test_malformed_finality_after_submission_keeps_the_submission(self):
        self.submission()
        (self.run_path / "guest-finality.json").write_bytes(b"{not json")
        op, evidence = self.operator("finality")
        with host_mounts(self.root), patch.object(launch, "guest_frames", side_effect=receipt_frames()), \
                self.assertRaises(launch.Refused):
            op.pull_receipts()
        self.assertTrue((evidence / "score.json.submission.json").exists())

    def test_missing_markdown_on_final_parity_is_incomplete(self):
        self.complete()
        os.remove(self.run_path / "score.md")
        op, evidence = self.operator("no-md")
        result = self.pull(op)
        self.assertTrue(result["final"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["files"][launch.GUEST_SCORE_MD]["state"], "absent")

    def test_read_refuses_symlink_hardlink_oversize_and_writable_files(self):
        self.complete()
        os.remove(self.run_path / "score.md")
        os.symlink(self.outside, self.run_path / "score.md")
        os.remove(self.run_path / "score.json")
        os.link(self.outside, self.run_path / "score.json")
        op, evidence = self.operator("refuse")
        with self.assertRaises(launch.Refused):
            self.pull(op)
        self.assertTrue((evidence / "score.json.submission.json").exists())
        self.assertFalse((evidence / "score.md").exists())

    def test_read_refuses_a_file_mutated_over_the_read(self):
        self.complete()
        real_read = os.read
        target = (self.run_path / "score.json").stat().st_ino
        touched = []

        def mutating_read(fd, size):
            chunk = real_read(fd, size)
            if not touched and os.fstat(fd).st_ino == target:
                touched.append(True)
                os.utime(self.run_path / "score.json", ns=(1, 1))
            return chunk

        with host_mounts(self.root), patch.object(launch.os, "read", side_effect=mutating_read):
            buffer = io.BytesIO()
            launch.read_guest_stream({"anchor": self.op.anchor, "files": launch.GUEST_RECEIPTS,
                                      "execution_id": self.cfg["id"]}, buffer)
        self.assertEqual(touched, [True])
        names = {}
        frames = launch.FrameReader(io.BytesIO(buffer.getvalue()).read)
        while True:
            try:
                header, _ = frames.frame()
            except launch.Refused:
                break
            names[header["name"]] = header
            if header["name"] == launch.GUEST_SCORE_MD:
                break
        self.assertEqual(names[launch.GUEST_SCORE_JSON]["reason"], "mutated-during-read")

    def test_submission_survives_a_later_host_collision(self):
        self.complete()
        op, evidence = self.operator("collide")
        (evidence / "score.json").write_bytes(b'{"old":true}')
        with host_mounts(self.root), patch.object(launch, "guest_frames", side_effect=receipt_frames()), \
                self.assertRaises(FileExistsError):
            op.pull_receipts()
        self.assertEqual((evidence / "score.json.submission.json").read_bytes(), launch.encode(score(self.cfg)[1]))
        self.assertEqual((evidence / "score.json").read_bytes(), b'{"old":true}')

    def test_publication_never_clobbers_and_never_replays(self):
        self.complete()
        op, evidence = self.operator("replay")
        (evidence / "score.json.submission.json").write_bytes(b"prior")
        with host_mounts(self.root), patch.object(launch, "guest_frames", side_effect=receipt_frames()) as transport, \
                self.assertRaises(FileExistsError):
            op.pull_receipts()
        self.assertEqual((evidence / "score.json.submission.json").read_bytes(), b"prior")
        transport.assert_called_once()

    def test_pull_uses_stable_timeout_regardless_of_budget(self):
        self.complete()
        op, _ = self.operator("timeout")
        op.phase_end = time.monotonic() - 5
        with host_mounts(self.root), patch.object(launch, "guest_frames", side_effect=receipt_frames()) as transport:
            op.pull_receipts()
        self.assertEqual(transport.call_args.args[2], launch.RECEIPT_PULL_TIMEOUT)

    def test_guest_frames_bounds_output_and_wall_time(self):
        python = [sys.executable, "-I", "-B", "-c"]
        with self.assertRaises(launch.Refused):
            producer = [*python, "import sys; sys.stdout.buffer.write(b'x' * 100)"]
            with launch.guest_frames(producer, {}, 10, b"", 10) as f:
                f.frame()
        started = time.monotonic()
        with self.assertRaises(launch.Refused):
            with launch.guest_frames([*python, "import time; time.sleep(60)"], {}, 0.5, b"", 10) as f:
                f.frame()
        self.assertLess(time.monotonic() - started, 20)


@unittest.skipUnless(LINUX, "guest preflight needs /proc (Linux guest)")
class GuestLive(FakeOperator):
    # Real preflight, real frame protocol, and real publication. Only the benchmark body and the closeout stages
    # are simulated, and each scenario states what the producer leaves in the run directory.
    def __init__(self, cfg, directory, failure=None, scenario="complete"):
        super().__init__(cfg, directory, failure)
        self.scenario = scenario
        self.arm = self.record_arm

    def record_arm(self, seconds):
        self.calls.append(f"arm:{seconds}")
        signal.setitimer(signal.ITIMER_REAL, seconds)

    def verify_guest_listener(self, present):
        return self.stage("guest-listeners")

    def start_guest_forward(self):
        self.stage("guest-forward")

    def benchmark(self):
        run = Path(self.cfg["guest"]["run_dir"])
        pid = dead_pid()
        (run / "score.json.submission.json").write_bytes(launch.encode(score(self.cfg)[1]))
        if self.scenario == "preexisting_host_score":
            (self.dir / "score.json").write_bytes(b'{"old":true}')
        if self.scenario in ("complete", "preexisting_host_score", "symlink_md", "no_md", "bad_meta"):
            (run / "score.json").write_bytes(launch.encode(score(self.cfg)[0]))
        if self.scenario == "symlink_md":
            (run / "score.md").symlink_to(self.dir / "outside")
        elif self.scenario in ("complete", "preexisting_host_score", "bad_meta"):
            (run / "score.md").write_bytes(b"# score")
        if self.scenario == "timeout":
            (run / "score.json").write_bytes(b'{"partial":true}')
        if self.scenario == "bad_finality":
            (run / "guest-finality.json").write_bytes(b"{garbled")
            (run / "guest-producer.json").write_bytes(launch.encode({"pgid": pid, "execution_id": self.cfg["id"]}))
            self.stage("benchmark")
            return
        failed = self.failure == "benchmark"
        record = {"role": "benchmark", "execution_id": self.cfg["id"], "timed_out": self.scenario == "timeout",
                  "quiesced": True, "returncode": 1 if failed or self.scenario == "timeout" else 0}
        (run / "guest-producer.json").write_bytes(launch.encode({"pgid": pid, "execution_id": self.cfg["id"]}))
        (run / "guest-finality.json").write_bytes(launch.encode(record))
        self.stage("benchmark")

    def drain(self, initial):
        return self.stage("drain", {"zero_native": self.failure != "native"})


def live_run(root, scenario="complete", failure=None, prepare_failure=False, mangle=None, operator_class=GuestLive):
    cfg = staged_guest(root)
    op = operator_class(cfg, root, failure, scenario)
    prepare = guest_prepare_transport
    if prepare_failure:
        def prepare(*args, **kwargs):
            raise launch.Refused("prepare drift")
    with host_mounts(root), patch.object(launch, "run_command", side_effect=prepare), \
            patch.object(launch, "guest_frames", side_effect=receipt_frames(mangle)):
        rc = op.run()
    closeout = launch.get_json(op.dir / "closeout.json") if (op.dir / "closeout.json").exists() else None
    return rc, op, closeout


@unittest.skipUnless(LINUX, "guest preflight needs /proc (Linux guest)")
class GuestLocalLifecycle(unittest.TestCase):
    def setUp(self):
        self.previous_umask = os.umask(0o022)
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve()

    def tearDown(self):
        self.tmp.cleanup()
        os.umask(self.previous_umask)

    def arms(self, op):
        return [c for c in op.calls if c.startswith("arm:")]

    def test_verified_export_pulls_all_three_after_closeout_and_releases(self):
        rc, op, closeout = live_run(self.root)
        self.assertEqual(rc, 0, op.calls)
        self.assertFalse(op.interlock.exists())
        self.assertTrue(closeout["verified_parity"])
        self.assertTrue(closeout["guest_receipts_pulled"])
        self.assertTrue(closeout["guest_final"])
        self.assertTrue(closeout["guest_receipts_complete"])
        self.assertTrue((op.dir / "guest-preflight.json").exists())
        self.assertLess(op.calls.index("guest-listeners"), op.calls.index("deploy-active"))
        self.assertLess(op.calls.index("revoke"), op.calls.index("arm:60"))
        self.assertEqual(self.arms(op), ["arm:60", "arm:0"])

    def test_failed_transfer_keeps_stop_rollback_drain_and_revocation_and_stays_unresolved(self):
        with patch.object(launch.Operator, "pull_receipts", side_effect=launch.Refused("transfer failed")):
            rc, op, closeout = live_run(self.root)
        self.assertEqual(rc, 2)
        self.assertTrue(op.interlock.exists())
        self.assertFalse(closeout["verified_parity"])
        self.assertFalse(closeout["guest_receipts_pulled"])
        for name in ("profile-stop", "rollback", "drain", "fence", "revoke"):
            self.assertIn(name, op.calls)
        self.assertEqual(op.calls.count("benchmark"), 1)
        self.assertLess(op.calls.index("revoke"), op.calls.index("arm:60"))

    def test_timed_out_benchmark_pulls_submission_and_withholds_score_files(self):
        rc, op, closeout = live_run(self.root, scenario="timeout")
        self.assertEqual(rc, 2)
        self.assertTrue(op.interlock.exists())
        self.assertFalse(closeout["guest_final"])
        self.assertTrue((op.dir / "score.json.submission.json").exists())
        self.assertFalse((op.dir / "score.json").exists())

    def test_host_collision_after_submission_leaves_launch_unresolved(self):
        rc, op, closeout = live_run(self.root, scenario="preexisting_host_score")
        self.assertEqual(rc, 2)
        self.assertTrue(op.interlock.exists())
        self.assertTrue((op.dir / "score.json.submission.json").exists())
        self.assertFalse(closeout["verified_parity"])

    def test_refused_markdown_stays_unresolved_with_earlier_receipts_durable(self):
        rc, op, closeout = live_run(self.root, scenario="symlink_md")
        self.assertEqual(rc, 2)
        self.assertTrue(op.interlock.exists())
        self.assertTrue((op.dir / "score.json.submission.json").exists())
        self.assertTrue((op.dir / "score.json").exists())
        self.assertFalse((op.dir / "score.md").exists())
        self.assertFalse(closeout["guest_receipts_complete"])
        self.assertFalse(closeout["verified_parity"])

    def test_missing_markdown_is_unresolved_even_with_valid_final_parity(self):
        rc, op, closeout = live_run(self.root, scenario="no_md")
        self.assertEqual(rc, 2)
        self.assertTrue(closeout["guest_final"])
        self.assertFalse(closeout["guest_receipts_complete"])
        self.assertFalse(closeout["verified_parity"])
        self.assertTrue(op.interlock.exists())

    def test_bad_late_framing_keeps_the_valid_submission_and_stays_unresolved(self):
        def corrupt_meta(data):
            return data.replace(b'"name":"guest-meta"', b'"name":"guest-meta" BROKEN', 1)

        rc, op, closeout = live_run(self.root, scenario="bad_meta", mangle=corrupt_meta)
        self.assertEqual(rc, 2)
        self.assertTrue((op.dir / "score.json.submission.json").exists())
        self.assertFalse(closeout["guest_receipts_complete"])
        self.assertTrue(op.interlock.exists())

    def test_malformed_finality_keeps_the_submission_and_stays_unresolved(self):
        rc, op, closeout = live_run(self.root, scenario="bad_finality")
        self.assertEqual(rc, 2)
        self.assertTrue((op.dir / "score.json.submission.json").exists())
        self.assertFalse(closeout["guest_receipts_complete"])
        self.assertTrue(op.interlock.exists())

    def test_ambiguous_benchmark_pulls_partial_submission_without_replay(self):
        rc, op, closeout = live_run(self.root, failure="benchmark")
        self.assertEqual(rc, 2)
        self.assertEqual(op.calls.count("benchmark"), 1)
        self.assertIn("fallback", op.calls)
        self.assertTrue(closeout["guest_receipts_pulled"])
        self.assertFalse(closeout["verified_parity"])
        self.assertTrue((op.dir / "score.json.submission.json").exists())
        self.assertTrue(op.interlock.exists())

    def test_preactivation_guest_drift_never_activates(self):
        rc, op, closeout = live_run(self.root, prepare_failure=True)
        self.assertEqual(rc, 2)
        self.assertNotIn("deploy-active", op.calls)
        self.assertNotIn("benchmark", op.calls)
        self.assertFalse(op.interlock.exists())

    def test_hung_closeout_hits_the_original_watchdog_with_no_extension(self):
        class Hung(GuestLive):
            def drain(self, initial):
                self.calls.append("drain-start")
                time.sleep(60)

        def expired(_signum, _frame):
            raise launch.Refused("detached closeout watchdog expired")

        previous = signal.signal(signal.SIGALRM, expired)
        try:
            op = Hung(staged_guest(self.root), self.root, None, "complete")
            signal.setitimer(signal.ITIMER_REAL, 2)
            started = time.monotonic()
            with host_mounts(self.root), patch.object(launch, "run_command", side_effect=guest_prepare_transport), \
                    patch.object(launch, "guest_frames", side_effect=receipt_frames()):
                rc = op.run()
            elapsed = time.monotonic() - started
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)
        self.assertIn("drain-start", op.calls)
        self.assertLess(elapsed, 10)
        self.assertEqual(self.arms(op), ["arm:60", "arm:0"])
        self.assertLess(op.calls.index("revoke"), op.calls.index("arm:60"))
        self.assertEqual(rc, 2)

    def test_shared_path_closeout_schema_is_unchanged(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root).resolve()
            op = FakeOperator(configuration(path), path)
            self.assertEqual(op.run(), 0)
            closeout = launch.get_json(op.dir / "closeout.json")
            self.assertEqual(set(closeout), {"result", "execution_id", "may_submit", "seeded", "closure_verified",
                                             "verified_parity", "unconfirmed_revocations",
                                             "billing_reconciliation"})


if __name__ == "__main__":
    unittest.main()
