import contextlib
import fcntl
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import socket
import tempfile
import threading
import time
import unittest
from typing import Any
from unittest.mock import Mock, patch

import launch  # pyright: ignore[reportImplicitRelativeImport]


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
        "source": {"revision": launch.REVISION, "tracked_tree": "clean",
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

    def version(self, role):
        return self.stage("verify-" + role, role)

    def apps(self, verify_images=False):
        return self.stage("apps", {"coordinator": [], "native": []})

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
        for before, after in (("aws-preflight", "deploy-active"), ("claim-fresh", "resume"),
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

    def test_unverified_closure_never_succeeds_or_unlocks_campaign(self):
        for scenario in ("rollback", "listeners", "unknown-fence", "native", "drain",
                         "w1-after", "revocation"):
            with self.subTest(scenario=scenario):
                rc, calls, result, held = self.run_fake(scenario)
                self.assertEqual(rc, 2)
                self.assertEqual(calls.count("benchmark"), 1)
                self.assertFalse(result["closure_verified"])
                self.assertTrue(held)
                if scenario in ("drain", "rollback", "listeners", "w1-after"):
                    self.assertNotIn("revoke", calls)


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

    def test_exact_score_and_terminal_record_required(self):
        cfg = configuration(Path("/"))
        doc, receipt = score(cfg)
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
        creds: dict[str, Any] = {"management": "mock", "registry": "mock", "coordinator": "mock", "leaf": "mock"}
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


if __name__ == "__main__":
    unittest.main()
