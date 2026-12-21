import base64
import contextlib
import fcntl
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import shlex
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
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
        for before, after in (("aws-preflight", "seed"), ("seed", "deploy-active"), ("claim-fresh", "resume"),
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


def offline_creds() -> dict[str, Any]:
    return {"management": "offline", "coordinator": "offline", "leaf": "offline",
            "scopes": {role: {"id": "offline", "key": "offline"} for role in launch.SCOPES}}


def staged_guest(root: Path) -> dict[str, Any]:
    # Host copies and guest copies hold the same bytes at different paths, as on a mount-free guest.
    cfg = configuration(root)
    cfg["files"] = {}
    cfg["guest"] = {"ssh": "/test/ssh", "config": "/test/config", "host": "offline",
                    "python": "/test/python", "launcher": "/test/launcher", "inputs": {},
                    "run_dir": str(root / "run"), "min_free_bytes": 1 << 30}
    for role in launch.GUEST_INPUT_ROLES:
        host, guest = root / "host" / role, root / "guest" / role
        host.parent.mkdir(parents=True, exist_ok=True)
        guest.parent.mkdir(parents=True, exist_ok=True)
        host.write_bytes(f"{role} bytes".encode())
        guest.write_bytes(host.read_bytes())
        # Pin the mode: the guest rule refuses group- or world-writable inputs, and umask varies by host.
        guest.chmod(0o644)
        cfg["files"][role] = {"path": str(host), "sha256": launch.sha(host)}
        cfg["guest"]["inputs"][role] = str(guest)
    return cfg


def guest_prepare_transport(args, env, timeout=None, capture=True, payload=None):
    # Simulates the pinned SSH route by running the guest helper in-process.
    return launch.prepare_guest(launch.decode(payload))


def receipt_transport(args, env, timeout, payload, limit):
    head, _, body = launch.read_guest(launch.decode(payload)).partition(b"\n")
    return head, body


class GuestFake(FakeOperator):
    def verify_guest_listener(self, present):
        return self.stage("guest-listeners")

    def start_guest_forward(self):
        self.stage("guest-forward")

    def guest_prepare(self):
        return self.stage("guest-prepare", {"run_dir": self.cfg["guest"]["run_dir"]})

    def benchmark(self):
        # No host score files exist before the receipt pull, exactly as in guest-local launches.
        self.stage("benchmark")

    def pull_receipts(self):
        self.stage("pull")
        card, receipt = score(self.cfg)
        launch.publish_no_clobber(self.dir / "score.json.submission.json", launch.encode(receipt))
        if self.failure is None:
            launch.publish_no_clobber(self.dir / "score.json", launch.encode(card))
        return {}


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

    def test_guest_local_contract_is_all_or_nothing_and_canonical(self):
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
                "tiny reserve": {**base, "min_free_bytes": 1 << 20},
            }
            for name, guest in cases.items():
                with self.subTest(name=name), self.assertRaises(launch.Refused):
                    launch.validate_guest_local(guest)
            launch.validate_guest_local(base)

    def test_filesystem_type_uses_longest_mount_prefix_and_decodes_escapes(self):
        with tempfile.TemporaryDirectory() as root:
            table = Path(root) / "mountinfo"
            table.write_text(
                "21 1 8:1 / / rw,relatime - ext4 /dev/root rw\n"
                "30 21 0:30 / /mnt/archil rw - fuse.archil host rw\n"
                "31 30 0:31 / /mnt/archil/with\\040space rw - ext4 /dev/scratch rw\n"
            )
            check = {"/home/operator": "ext4", "/mnt/archil/work": "fuse.archil",
                     "/mnt/archil/with space/run": "ext4", "/mnt/archilx": "ext4"}
            for path, expected in check.items():
                with self.subTest(path=path):
                    self.assertEqual(launch.fs_type(path, mountinfo=str(table)), expected)

    def test_guest_benchmark_uses_guest_paths_and_never_host_paths(self):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            op = launch.Operator(cfg, offline_creds(), root_path / "evidence",
                                 time.monotonic() + 800, root_path / "lock")
            (root_path / "evidence").mkdir()
            with patch.object(op, "bench_command") as command:
                op.benchmark()
            role, argv, env, _ = command.call_args.args
            self.assertEqual(role, "benchmark")
            self.assertEqual(argv[0], cfg["guest"]["inputs"]["benchmark"])
            self.assertEqual(argv[argv.index("--dataset") + 1], cfg["guest"]["inputs"]["dataset"])
            self.assertEqual(argv[argv.index("--pricing") + 1], cfg["guest"]["inputs"]["pricing"])
            self.assertEqual(argv[argv.index("--json") + 1], str(root_path / "run" / "score.json"))
            self.assertEqual(argv[argv.index("--markdown") + 1], str(root_path / "run" / "score.md"))
            self.assertEqual(env["TMPDIR"], str(root_path / "run"))
            host = str(root_path / "host")
            self.assertFalse(any(host in str(value) for value in [*argv, *env.values()]))

    def test_guest_prepare_creates_fresh_private_run_dir_after_exact_input_checks(self):
        with tempfile.TemporaryDirectory() as root, patch.object(launch, "fs_type", return_value="ext4"), \
                patch.object(launch, "run_command", side_effect=guest_prepare_transport):
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            op = launch.Operator(cfg, offline_creds(), root_path, time.monotonic() + 800, root_path / "lock")
            result = op.guest_prepare()
            self.assertEqual(result["inputs"], {r: cfg["files"][r]["sha256"] for r in launch.GUEST_INPUT_ROLES})
            self.assertEqual(stat.S_IMODE((root_path / "run").stat().st_mode), 0o700)

    def test_preactivation_drift_refuses_before_any_mutation(self):
        # Each case must refuse inside the guest-prepare step, before the launch touches the provider.
        for case in ("guest hash", "guest missing", "guest symlink", "host pin", "run dir exists",
                     "scratch reserve", "non-ext4"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as root:
                root_path = Path(root).resolve()
                cfg = staged_guest(root_path)
                guest_paths = cfg["guest"]["inputs"]
                op = launch.Operator(cfg, offline_creds(), root_path, time.monotonic() + 800,
                                     root_path / "lock")
                filesystem = "apfs" if case == "non-ext4" else "ext4"
                if case == "guest hash":
                    Path(guest_paths["benchmark"]).write_bytes(b"different bytes")
                elif case == "guest missing":
                    Path(guest_paths["pricing"]).unlink()
                elif case == "guest symlink":
                    target = root_path / "elsewhere"
                    target.write_bytes(b"dataset bytes")
                    Path(guest_paths["dataset"]).unlink()
                    Path(guest_paths["dataset"]).symlink_to(target)
                elif case == "host pin":
                    cfg["files"]["front_door"]["sha256"] = "0" * 64
                elif case == "run dir exists":
                    (root_path / "run").mkdir(mode=0o700)
                elif case == "scratch reserve":
                    cfg["guest"]["min_free_bytes"] = 1 << 50
                with patch.object(launch, "fs_type", return_value=filesystem), \
                        patch.object(launch, "run_command", side_effect=guest_prepare_transport), \
                        self.assertRaises(launch.Refused):
                    op.guest_prepare()
                if case != "run dir exists":
                    self.assertFalse((root_path / "run").exists())

    def test_guest_receipts_publish_present_files_and_refuse_unsafe_ones(self):
        with tempfile.TemporaryDirectory() as root, patch.object(launch, "fs_type", return_value="ext4"), \
                patch.object(launch, "run_stream", side_effect=receipt_transport):
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            run = root_path / "run"
            run.mkdir(mode=0o700)
            (run / "score.json.submission.json").write_bytes(b'{"state":"may_have_submitted"}')
            (run / "score.json").write_bytes(b'{"mode":"score"}')
            outside = root_path / "outside.md"
            outside.write_text("not a receipt")
            (run / "score.md").symlink_to(outside)
            op = launch.Operator(cfg, offline_creds(), root_path / "evidence",
                                 time.monotonic() + 800, root_path / "lock")
            (root_path / "evidence").mkdir()
            with self.assertRaises(launch.Refused):
                op.pull_receipts()
            self.assertEqual((op.dir / "score.json.submission.json").read_bytes(),
                             b'{"state":"may_have_submitted"}')
            self.assertEqual((op.dir / "score.json").read_bytes(), b'{"mode":"score"}')
            self.assertFalse((op.dir / "score.md").exists())
            self.assertEqual(sorted(p.name for p in op.dir.iterdir() if p.name.startswith(".")), [])
            manifest = launch.get_json(op.dir / "guest-receipt-manifest.json")
            self.assertEqual(manifest["score.md"], {"state": "refused"})

    def test_guest_receipts_refuse_oversize_and_pull_partial_submission_only(self):
        with tempfile.TemporaryDirectory() as root, patch.object(launch, "fs_type", return_value="ext4"), \
                patch.object(launch, "run_stream", side_effect=receipt_transport):
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            run = root_path / "run"
            run.mkdir(mode=0o700)
            (run / "score.md").write_bytes(b"x" * ((1 << 20) + 1))
            op = launch.Operator(cfg, offline_creds(), root_path / "evidence",
                                 time.monotonic() + 800, root_path / "lock")
            (root_path / "evidence").mkdir()
            with self.assertRaises(launch.Refused):
                op.pull_receipts()
            self.assertFalse((op.dir / "score.md").exists())
            # A failed benchmark can leave only the pre-POST submission receipt.
            # Each launch pulls once into its own evidence directory; a later pull never replaces a manifest.
            (run / "score.md").unlink()
            (run / "score.json.submission.json").write_bytes(b'{"state":"may_have_submitted"}')
            partial_dir = root_path / "evidence-partial"
            partial_dir.mkdir()
            partial = launch.Operator(cfg, offline_creds(), partial_dir, time.monotonic() + 800,
                                      root_path / "lock")
            self.assertEqual(partial.pull_receipts()["score.json"], {"state": "absent"})
            self.assertEqual((partial.dir / "score.json.submission.json").read_bytes(),
                             b'{"state":"may_have_submitted"}')
            self.assertFalse((partial.dir / "score.json").exists())

    def test_receipt_publication_never_clobbers_and_never_replays(self):
        with tempfile.TemporaryDirectory() as root, patch.object(launch, "fs_type", return_value="ext4"), \
                patch.object(launch, "run_stream", side_effect=receipt_transport) as transport:
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            run = root_path / "run"
            run.mkdir(mode=0o700)
            (run / "score.json").write_bytes(b'{"new":true}')
            evidence = root_path / "evidence"
            evidence.mkdir()
            (evidence / "score.json").write_bytes(b'{"old":true}')
            op = launch.Operator(cfg, offline_creds(), evidence, time.monotonic() + 800, root_path / "lock")
            with self.assertRaises(FileExistsError):
                op.pull_receipts()
            self.assertEqual((evidence / "score.json").read_bytes(), b'{"old":true}')
            self.assertEqual(sorted(p.name for p in evidence.iterdir()), ["score.json"])
            transport.assert_called_once()

    def test_receipt_transfer_uses_stable_timeout_regardless_of_budget(self):
        with tempfile.TemporaryDirectory() as root, patch.object(launch, "fs_type", return_value="ext4"), \
                patch.object(launch, "run_stream", side_effect=receipt_transport) as transport:
            root_path = Path(root).resolve()
            cfg = staged_guest(root_path)
            (root_path / "run").mkdir(mode=0o700)
            (root_path / "evidence").mkdir()
            op = launch.Operator(cfg, offline_creds(), root_path / "evidence",
                                 time.monotonic() + 800, root_path / "lock")
            op.phase_end = time.monotonic() - 5
            op.pull_receipts()
            self.assertEqual(transport.call_args.args[2], launch.RECEIPT_PULL_TIMEOUT)

    def test_stream_transport_bounds_output_and_wall_time(self):
        python = [sys.executable, "-I", "-B", "-c"]
        with self.assertRaises(launch.Refused):
            launch.run_stream([*python, "import sys; sys.stdout.buffer.write(b'x' * 100)"],
                              {}, 10, b"", 10)
        started = time.monotonic()
        with self.assertRaises(launch.Refused):
            launch.run_stream([*python, "import time; time.sleep(60)"], {}, 0.5, b"", 10)
        self.assertLess(time.monotonic() - started, 20)
        head, body = launch.run_stream([*python, "import sys; sys.stdout.buffer.write(b'h\\nbody')"],
                                       {}, 10, b"", 100)
        self.assertEqual((head, body), (b"h", b"body"))


class GuestLocalLifecycle(unittest.TestCase):
    def run_guest(self, failure=None):
        with tempfile.TemporaryDirectory() as root:
            root_path = Path(root).resolve()
            cfg = configuration(root_path)
            cfg["guest"] = {"ssh": "/test/ssh", "config": "/test/config", "host": "offline",
                            "python": "/test/python", "launcher": "/test/launcher",
                            "inputs": {r: f"/guest/{r}" for r in launch.GUEST_INPUT_ROLES},
                            "run_dir": str(root_path / "run"), "min_free_bytes": 1 << 30}
            op = GuestFake(cfg, root_path, failure)
            rc = op.run()
            closeout = launch.get_json(op.dir / "closeout.json")
            return rc, op.calls, closeout, op.interlock.exists()

    def test_verified_guest_export_pulls_after_closeout_and_releases(self):
        rc, calls, closeout, held = self.run_guest()
        self.assertEqual(rc, 0)
        self.assertFalse(held)
        self.assertTrue(closeout["verified_parity"])
        self.assertTrue(closeout["guest_receipts_pulled"])
        for before, after in (("guest-prepare", "deploy-active"), ("fence", "pull"),
                              ("profile-stop", "rollback"), ("revoke", "pull")):
            self.assertLess(calls.index(before), calls.index(after))

    def test_failed_receipt_transfer_keeps_stop_rollback_drain_and_revocation(self):
        rc, calls, closeout, held = self.run_guest("pull")
        self.assertEqual(rc, 2)
        self.assertTrue(held)
        self.assertFalse(closeout["verified_parity"])
        self.assertFalse(closeout["guest_receipts_pulled"])
        self.assertEqual(calls.count("benchmark"), 1)
        for name in ("profile-stop", "rollback", "drain", "fence", "revoke"):
            self.assertIn(name, calls)
        self.assertLess(calls.index("profile-stop"), calls.index("pull"))
        self.assertLess(calls.index("revoke"), calls.index("pull"))

    def test_preactivation_guest_drift_never_activates(self):
        rc, calls, closeout, held = self.run_guest("guest-prepare")
        self.assertEqual(rc, 2)
        self.assertNotIn("deploy-active", calls)
        self.assertNotIn("benchmark", calls)
        self.assertFalse(held)

    def test_ambiguous_benchmark_pulls_partial_submission_without_replay(self):
        rc, calls, closeout, held = self.run_guest("benchmark")
        self.assertEqual(rc, 2)
        self.assertEqual(calls.count("benchmark"), 1)
        self.assertIn("pull", calls)
        self.assertIn("fallback", calls)
        self.assertTrue(closeout["guest_receipts_pulled"])
        self.assertFalse(closeout["verified_parity"])
        self.assertTrue(held)


if __name__ == "__main__":
    unittest.main()
