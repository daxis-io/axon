import copy
from types import SimpleNamespace
import datetime as dt
import io
import json
import os
from pathlib import Path
import pty
import select
import signal
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

import offline_test
from kit import main
from live import Cloud, configs, part_form, worker_metadata
from model import (
    APPROVALS, EXPECTED, FIXTURE, HERE, LOCKDOWN_ENV, SCAN, Journal, Plan, Refused, approval, canonical,
    consume_run, digest, write_private,
)
from run import Attempt, classify, execute
from watch import read_pipe


class SimulatedCrash(BaseException):
    pass


class Clock:
    def __init__(self):
        self.value = 1_800_000_000

    def now(self):
        return self.value

    def sleep(self, seconds):
        self.value += seconds


def manifest():
    image = "sha256:" + "a" * 64
    return {"schema": 1, "account": "a" * 32, "commit": "b" * 40, "run_id": "1234567890abcdef",
            "diagnostic": False, "image": {"source": "ghcr.io/daxis-io/axon-ballista@" + image, "digest": image,
                                           "build_commit": "c" * 40, "build_run": 100},
            "worker_sha256": {lane + ".js": digest(lane.encode()) for lane in ("stop", "leaf", "door")},
            "scan_sha256": SCAN, "fixture_sha256": {k: v["sha256"] for k, v in FIXTURE.items()},
            "wrangler": {"version": "4.177.0", "node": "22.19.0", "cli_sha256": "d" * 64}}


def exp(seconds):
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).isoformat()


def approved(plan, clock):
    return {"manifest_sha256": plan.digest, "owner": "test-owner", "approvals": sorted(APPROVALS),
            "diagnostic": False, "limits": {"attempts": 1, "cutoff_seconds": 600, "expected_usd": 1},
            "expires_at": exp(clock.now() + 5000), "token_expires_at": exp(clock.now() + 5000),
            "token_id": "a" * 32, "token_permissions": ["b" * 32],
            "allowances": {"container_seconds": 1000, "worker_requests": 1000, "r2_class_a": 100,
                           "r2_class_b": 100, "r2_storage_bytes": 2_000_000,
                           "checked_at": exp(clock.now()), "spending_restriction_checked": True}}


class Stub:
    def __init__(self, plan, clock, fail=None):
        self.plan, self.clock, self.fail = plan, clock, fail
        self.live = {}
        self.calls = []
        self.door = None
        self.posts = 0
        self.stopped = False

    def event(self, label):
        self.calls.append(label)
        if label == self.fail:
            self.fail = None
            raise Refused("injected " + label)

    def preflight(self, owner, now):
        self.event("preflight")
        return {"token_id": owner["token_id"]}

    def image_source(self):
        self.event("source")

    def inventory(self):
        self.event("inventory")
        return {kind: {name: identity for (k, name), identity in self.live.items() if k == kind}
                for kind in ("app", "worker", "bucket", "image")}

    def identity(self, kind, name):
        return self.live.get((kind, name))

    def create(self, kind, name, payload):
        self.event("create:" + kind + ":" + name)
        identity = digest(payload) if kind == "object" else "identity-" + name
        self.live[kind, name] = identity
        if kind == "object" and name.endswith("/" + self.plan.stop_key):
            self.stopped = True
        return identity

    def upload_worker(self, role, secrets, expected):
        self.event("upload:" + role)
        assert self.identity("worker", self.plan.names[role]) == expected

    def application_body(self):
        self.event("application-body")
        return {}

    def ready(self, app, expected):
        self.event("ready")
        return {"id": app}

    def instances(self, app):
        self.event("instances")
        return []

    def start_bridge(self):
        self.event("start-bridge")

    def close_bridge(self):
        self.event("close-bridge")

    def bridge(self, method, execution_id, secret):
        if method == "GET":
            self.event("get")
            return (200, self.door) if self.door else (404, {"error": "no_claim"})
        if self.stopped:
            self.event("stop-proof")
            return 503, {"error": "stopped"}
        self.posts += 1
        now = int(self.clock.now() * 1000)
        self.door = {
            "id": execution_id, "claimedAt": now, "startAt": now, "queryAt": now, "savedAt": now,
            "answer": {"ok": True, "output": EXPECTED["output"]},
            "scans": [{"partition": i, "receipt": {"ok": True, "status": 200, "r2Gets": 3,
                      "leafMs": 15, "handlerMs": 20}} for i in (0, 1)],
            "shutdown": {"by": "door", "asked": True, "finishedAt": now}, "exit": {"code": 0, "forced": False},
        }
        self.event("post")
        return 200, self.door

    def delete(self, kind, name, identity):
        assert self.live[kind, name] == identity
        self.event("delete:" + kind + ":" + name)
        del self.live[kind, name]
        if kind == "object" and name.endswith("/" + self.plan.stop_key):
            self.stopped = False

    def usage(self):
        self.event("usage")
        return {"instances": 0}

    def process_events(self, start, end):
        self.event("process-events")
        return [{"event": "exit"}]


class KitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.clock = Clock()
        self.manifest = self.root / "manifest.json"
        write_private(self.manifest, manifest())
        self.plan = Plan(self.manifest)
        self.approval = self.root / "approval.json"
        write_private(self.approval, approved(self.plan, self.clock))
        self.owner = approval(self.approval, self.plan, self.clock.now())
        self.files = {
            "fixture/" + name: (HERE.parent / "ballista-width-one-bridge" / "setup" / "fixture" / name).read_bytes()
            for name in FIXTURE
        }
        self.counter = 0

    def fixture(self, fault=None):
        self.counter += 1
        journal = Journal(self.root / f"run-{self.counter}", self.plan, create=True)
        stub = Stub(self.plan, self.clock, fail=fault)
        attempt = Attempt(self.plan, journal, stub, self.clock.now, self.clock.sleep,
                          secrets=("secret-runtime-value", "secret-leaf-value", 'masked "credential"'))
        return stub, attempt

    def run_case(self, fault=None, confirm=lambda phrase: phrase, cleanup_check=True):
        stub, attempt = self.fixture(fault)

        def arm(deadline):
            stub.event("arm-cutoff")
            self.assertGreater(deadline, self.clock.now())
            self.assertIsNotNone(attempt.journal.read().get("attempt"))

        result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value", confirm, arm)
        self.assertLessEqual(stub.posts, 1)
        if cleanup_check:
            for kind, name in stub.live:
                self.assertTrue(any(name in line for line in result["manual"]), f"unreported leftover: {kind} {name}")
        return stub, attempt, result

    def test_dry_run_refuses_any_network_and_needs_no_credentials(self):
        with self.assertRaisesRegex(AssertionError, "real network operation"):
            offline_test.connection_must_fail()
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(["dry-run", "--manifest", str(self.manifest)]), 0)
        plan = json.loads(output.getvalue())
        self.assertEqual(plan["resources"], self.plan.resources())
        self.assertEqual(plan["deletion_order"], self.plan.deletion())
        self.assertEqual(plan["cutoff"]["seconds"], 600)
        self.assertIn("ghcr.io", plan["image_copy"]["source"])

    def test_ci_refuses_even_with_inputs_and_approval(self):
        with patch("kit.os.environ", {"CI": "true"}):
            with self.assertRaisesRegex(Refused, "unavailable in CI"):
                main(["run", "--manifest", str(self.manifest), "--approval", str(self.approval)])

    def test_exact_manifest_approval_scope_and_expiry(self):
        for change in ({"manifest_sha256": "0" * 64}, {"expires_at": exp(self.clock.now() - 1)},
                       {"approvals": ["manifest"]}, {"diagnostic": True}):
            with self.subTest(change=change):
                write_private(self.approval, {**self.owner, **change})
                with self.assertRaises(Refused):
                    approval(self.approval, self.plan, self.clock.now())

    def test_consumed_run_refuses_a_second_state_directory(self):
        with patch("model.pwd.getpwuid", return_value=SimpleNamespace(pw_dir=str(self.root))):
            consume_run(self.plan)
            baseline = Journal(self.root / "other-state", self.plan, create=True)
            with self.assertRaisesRegex(Refused, "already consumed"):
                consume_run(baseline.plan)
            self.assertFalse(baseline.pending())

    def test_credential_in_approval_refuses_before_writing_state(self):
        secret = "synthetic-credential-in-approval"
        write_private(self.approval, {**self.owner, "owner": secret})
        state = self.root / "must-not-be-created"
        with patch("kit.time.time", return_value=self.clock.now()), \
             patch("kit.checkout_matches"), patch("kit.Plan.files", return_value={}), \
             patch("kit.runtime_credentials", return_value={"api_token": secret, "registry_pull": "synthetic-pull"}):
            with self.assertRaisesRegex(Refused, "contains a credential"):
                main(["run", "--manifest", str(self.manifest), "--approval", str(self.approval),
                      "--state", str(state), "--inputs", "/dummy", "--node", "/dummy",
                      "--wrangler", "/dummy", "--skopeo", "/dummy"])
        self.assertFalse(state.exists())

    def test_exact_pinned_scan_worker_and_fixture_mismatches_refuse(self):
        inputs = self.root / "inputs"
        for folder in ("scan", "workers", "fixture"):
            (inputs / folder).mkdir(parents=True, exist_ok=True)
        self.assertEqual(SCAN["index.js"], "1c43fac5966754611331e37102b9b0ed5a0bcf137d260b092a0bc94c1b8030cf")
        self.assertEqual(SCAN["index_bg.wasm"], "c57bbac08e3d56bdd2d34617d254ffcf7e99fadfdd98a1d16a209ac6734d5670")
        scan_stub = {"index.js": b"stub-js", "index_bg.wasm": b"stub-wasm"}
        for name, data in scan_stub.items():
            (inputs / "scan" / name).write_bytes(data)
        for name, data in self.files.items():
            (inputs / name).parent.mkdir(parents=True, exist_ok=True)
            (inputs / name).write_bytes(data)
        for lane in ("stop", "leaf", "door"):
            (inputs / "workers" / (lane + ".js")).write_bytes(lane.encode())
        with self.assertRaisesRegex(Refused, "scan/index.js"):
            self.plan.files(inputs)
        with patch("model.SCAN", {k: digest(v) for k, v in scan_stub.items()}):
            self.assertEqual(self.plan.files(inputs)["scan/index_bg.wasm"], b"stub-wasm")
            for name in ("scan/index_bg.wasm", "workers/door.js", "fixture/sales.parquet"):
                path = inputs / name
                original = path.read_bytes()
                path.write_bytes(b"corrupt")
                with self.assertRaises(Refused):
                    self.plan.files(inputs)
                path.write_bytes(original)

    def test_render_private_configs_and_secrets_only_in_multipart(self):
        for lane, config in configs(self.plan).items():
            rendered = canonical(config)
            self.assertNotIn(b"<operator", rendered)
            self.assertFalse(config["workers_dev"])
            self.assertFalse(config["preview_urls"])
            self.assertNotIn("routes", config)
            self.assertTrue(config["observability"]["enabled"])
            self.assertNotIn(b"secret-runtime-value", rendered)
        door = configs(self.plan)["door"]
        self.assertEqual(door["vars"]["OBSERVE_BALLISTA_PORTS"], "0")
        self.assertEqual(door["containers"][0]["max_instances"], 1)
        form, _ = part_form(worker_metadata(door, {"DOOR_SECRET": "secret-runtime-value"}), {"door.js": b"test"})
        self.assertIn(b"secret-runtime-value", form)
        self.assertIn(b'"new_sqlite_classes":["Door"]', form)

    def test_private_bridge_command_keeps_remote_binding_enabled(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        cloud.node, cloud.wrangler = "/pinned/node", "/pinned/cli.js"
        with patch("live.subprocess.Popen") as launch:
            cloud.start_bridge()
            process = launch.call_args
            command = process.args[0]
            self.assertNotIn("--local", command)
            self.assertNotIn("--remote", command)
            self.assertEqual(command[command.index("--ip") + 1], "127.0.0.1")
            self.assertTrue(process.kwargs["start_new_session"])
            self.assertNotIn("synthetic-token", command)
            config = json.loads((self.root / "bridge.json").read_text())
            self.assertEqual(config["services"], [{"binding": "DOOR", "service": self.plan.names["door"],
                                                   "remote": True}])
            self.assertFalse(config["workers_dev"] or config["preview_urls"])
            self.assertFalse(config["dev"]["enable_containers"])
            cloud.close_bridge()
        with patch("live.http", return_value=(200, b"{}")) as http:
            cloud.bridge_process = Mock()
            cloud.bridge_process.poll.return_value = None
            cloud.bridge("POST", "test-id", "synthetic-door-secret")
            self.assertEqual(http.call_args.kwargs["timeout"], 115)
            cloud.bridge("GET", "test-id", "synthetic-door-secret")
            self.assertEqual(http.call_args.kwargs["timeout"], 8)

    def test_fixed_image_container_app_checks_namespace_and_capacity(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        with patch.object(cloud, "paging", return_value=[
            {"id": "irrelevant", "class": "Door", "script": self.plan.names["door"], "preview": True},
            {"id": "owned-namespace", "class": "Door", "script": self.plan.names["door"]},
        ]):
            app = cloud.application_body()
        self.assertEqual(app["durable_objects"], {"namespace_id": "owned-namespace"})
        self.assertEqual(app["configuration"], {"image": self.plan.image_ref, "instance_type": "standard-1"})
        self.assertEqual((app["instances"], app["max_instances"]), (0, 1))
        self.assertEqual(app["scheduling_policy"], "default")
        with patch.object(cloud, "api", return_value={**app, "id": "owned-app"}):
            self.assertEqual(cloud.ready("owned-app", app)["id"], "owned-app")
        with patch.object(cloud, "api", return_value={**app, "id": "other-app"}):
            with self.assertRaisesRegex(Refused, "configuration mismatch"):
                cloud.ready("owned-app", app)

    def test_read_only_preflight_and_existing_name_refusal(self):
        stub, attempt = self.fixture()
        attempt.preflight(self.owner)
        self.assertEqual(stub.calls, ["preflight", "source", "inventory"])
        stub.live["worker", self.plan.names["door"]] = "existing"
        with self.assertRaises(Refused):
            attempt.preflight(self.owner)
        self.assertFalse(attempt.journal.pending())

    def test_preflight_reads_account_token_capacity_without_mutation(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        resources = {"com.cloudflare.api.account." + self.plan.account: "*"}
        calls = {
            "": {"id": self.plan.account},
            "/tokens/verify": {"status": "active", "id": self.owner["token_id"]},
            "/tokens/" + self.owner["token_id"]: {
                "expires_on": self.owner["token_expires_at"],
                "policies": [{"effect": "allow", "resources": resources,
                              "permission_groups": [{"id": self.owner["token_permissions"][0]}]}],
            },
            "/workers/subdomain": {"subdomain": "test"},
            "/workers/scripts": [],
            "/workers/durable_objects/namespaces?per_page=100&page=1": {"result": []},
            "/containers/usage": {
                "maximum": {"vcpus": 1, "memory_mib": 5000, "disk_mb": 9000},
                "usage": {"vcpus": 0, "memory_mib": 0, "disk_mb": 0},
            },
        }

        def read_only(method, path, **_):
            self.assertEqual(method, "GET")
            return calls[path]

        with patch.object(cloud, "api", side_effect=read_only):
            self.assertEqual(cloud.preflight(self.owner, self.clock.now())["account"], self.plan.account)
            calls["/containers/usage"]["usage"]["vcpus"] = 0.6
            with self.assertRaisesRegex(Refused, "insufficient live Container"):
                cloud.preflight(self.owner, self.clock.now())
            resources["com.cloudflare.api.account.*"] = "*"
            with self.assertRaisesRegex(Refused, "scope differs"):
                cloud.preflight(self.owner, self.clock.now())

    def test_inventory_follows_app_and_bucket_cursors(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        replies = {
            "/containers/applications?per_page=100": {"result": [{"name": "first", "id": "one"}],
                                                      "result_info": {"next_page_token": "sent+by/server"}},
            "/containers/applications?per_page=100&page_token=sent%2Bby%2Fserver": {
                "result": [{"name": self.plan.names["app"], "id": "two"}]},
            "/r2/buckets?per_page=100": {"result": {"buckets": []}, "result_info": {"cursor": "next"}},
            "/r2/buckets?per_page=100&cursor=next": {
                "result": {"buckets": [{"name": "existing", "creation_date": "existing-id"}]}},
        }
        with patch.object(cloud, "api", side_effect=lambda method, path, **_: replies[path]), \
             patch.object(cloud, "workers", return_value=[]), \
             patch.object(cloud, "registry", return_value=(b'{"repositories":{}}', {})):
            inventory = cloud.inventory()
            self.assertEqual(inventory["app"], {"first": "one", self.plan.names["app"]: "two"})
            self.assertEqual(inventory["bucket"], {"existing": "existing-id"})
            self.assertEqual(cloud.identity("app", self.plan.names["app"]), "two")

    def test_exact_door_delete_can_remove_an_active_preview_reference(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        door = self.plan.names["door"]
        calls = []
        def api(method, path, **_):
            calls.append((method, path))
            return {"name": door, "id": "owned-id"}
        with patch.object(cloud, "api", side_effect=api):
            cloud.delete("worker", door, "owned-id")
            self.assertEqual(calls, [("GET", "/workers/workers/owned-id"),
                                     ("DELETE", "/workers/workers/owned-id?force=true")])
        with patch.object(cloud, "api", return_value={"name": "another-worker", "id": "owned-id"}) as adapter:
            with self.assertRaisesRegex(Refused, "different name"):
                cloud.delete("worker", door, "owned-id")
            self.assertEqual(adapter.call_count, 1)

    def test_order_stop_proof_one_post_and_evidence_before_deletion(self):
        stub, attempt, verdict = self.run_case()
        self.assertTrue(verdict["pass"])
        self.assertEqual(stub.posts, 1)
        upload_stages = [label for label in stub.calls if label.startswith("upload:")]
        self.assertEqual(upload_stages, ["upload:stop", "upload:leaf", "upload:door"])
        self.assertLess(stub.calls.index("ready"), stub.calls.index("stop-proof"))
        self.assertLess(stub.calls.index("stop-proof"), stub.calls.index("arm-cutoff"))
        self.assertLess(stub.calls.index("arm-cutoff"), stub.calls.index("post"))
        self.assertLess(stub.calls.index("process-events"), stub.calls.index("delete:app:" + self.plan.names["app"]))
        self.assertEqual([label for label in stub.calls if label.startswith("delete:")][-len(self.plan.deletion()):],
                         ["delete:" + kind + ":" + name for kind, name in self.plan.deletion()])
        self.assertEqual(attempt.journal.pending(), [])
        self.assertTrue((attempt.journal.dir / "before-delete.json").exists())
        for item in attempt.journal.dir.glob("*.json"):
            self.assertNotIn(b"secret-runtime-value", item.read_bytes())

    def test_distinct_confirmation_and_failed_stop_proof_prevent_query(self):
        for fault, confirm in (("stop-proof", lambda phrase: phrase), (None, lambda _: "yes")):
            stub, _, result = self.run_case(fault, confirm)
            self.assertFalse(result["pass"])
            self.assertEqual(stub.posts, 0)
            self.assertEqual(result["teardown"], "verified")

    def test_lost_post_reply_only_reads_back_same_id(self):
        stub, attempt, verdict = self.run_case("post")
        self.assertTrue(verdict["pass"])
        self.assertEqual(stub.posts, 1)
        self.assertEqual(attempt.journal.read()["attempt"]["id"], stub.door["id"])
        self.assertIn("get", stub.calls[stub.calls.index("post") + 1:])

    def test_crash_after_each_creation_before_receipt_leaves_only_exact_manual_item(self):
        for kind, name in self.plan.resources():
            with self.subTest(kind=kind, name=name):
                stub, attempt = self.fixture()
                value = b"data" if kind == "object" else None
                # These are the already-created parents at the crash boundary.
                for parent in ("control", "tables"):
                    bucket = self.plan.names[parent]
                    if kind == "object" and name.startswith(bucket + "/"):
                        attempt.own("bucket", bucket)
                original = stub.create

                def crash(k, n, payload):
                    original(k, n, payload)
                    raise SimulatedCrash()
                with patch.object(stub, "create", crash), self.assertRaises(SimulatedCrash):
                    attempt.own(kind, name, value)
                reopened = Journal(attempt.journal.dir, self.plan)
                self.assertEqual(reopened.entry(kind, name)["state"], "intent")
                leftovers = Attempt(self.plan, reopened, stub, self.clock.now, self.clock.sleep).cleanup()
                self.assertTrue(any(f"{kind} {name}" in step for step in leftovers["manual"]))
                self.assertIn((kind, name), stub.live)
                self.assertEqual(stub.posts, 0)

    def test_failure_injection_at_creation_setup_attempt_and_each_delete(self):
        setup = ["upload:stop", "upload:leaf", "upload:door", "application-body", "ready", "instances",
                 "start-bridge", "stop-proof", "get", "arm-cutoff", "post", "usage", "process-events", "close-bridge"]
        for fault in (setup + ["create:" + k + ":" + n for k, n in self.plan.resources()]
                      + ["delete:" + k + ":" + n for k, n in self.plan.deletion()]):
            with self.subTest(fault=fault):
                stub, _, _ = self.run_case(fault)
                self.assertIn(fault, stub.calls)
                self.assertLessEqual(stub.posts, 1)

    def test_expired_token_failed_delete_identity_mismatch_and_repeated_teardown(self):
        self.clock.value += 10_000
        with self.assertRaises(Refused):
            approval(self.approval, self.plan, self.clock.now())
        stub, attempt = self.fixture()
        name = self.plan.names["app"]
        identity = attempt.own("app", name)
        stub.live["app", name] = "replacement-id"
        self.assertTrue(attempt.cleanup()["errors"])
        self.assertNotIn("delete:app:" + name, stub.calls)
        stub.live["app", name] = identity
        stub.fail = "delete:app:" + name
        self.assertTrue(attempt.cleanup()["manual"])
        self.assertEqual(attempt.cleanup()["pending"], [])
        self.assertEqual(attempt.cleanup()["pending"], [])

    def test_cutoff_restores_stop_deletes_exact_app_and_door_and_confirms_absence(self):
        stub, attempt = self.fixture()
        attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
        attempt.journal.mark("object", attempt.stop_name, "temporarily_removed")
        stub.live.pop(("object", attempt.stop_name))
        stub.stopped = False
        receipt = attempt.cleanup(cutoff=True)
        self.assertTrue(receipt["cutoff_verified"])
        self.assertTrue(stub.stopped)
        self.assertNotIn(("app", self.plan.names["app"]), stub.live)
        self.assertNotIn(("worker", self.plan.names["door"]), stub.live)
        self.assertIn(("worker", self.plan.names["leaf"]), stub.live)
        self.assertEqual(stub.calls[-4:], ["delete:app:" + self.plan.names["app"], "instances",
                                          "delete:worker:" + self.plan.names["door"], "instances"])

    def test_cutoff_still_deletes_app_and_door_when_stop_identity_changes(self):
        stub, attempt = self.fixture()
        attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
        stub.live["object", attempt.stop_name] = "someone-elses-stop"
        receipt = attempt.cleanup(cutoff=True)
        self.assertFalse(receipt["cutoff_verified"])
        self.assertTrue(any(attempt.stop_name in error for error in receipt["errors"]))
        self.assertEqual(stub.live["object", attempt.stop_name], "someone-elses-stop")
        self.assertNotIn(("app", self.plan.names["app"]), stub.live)
        self.assertNotIn(("worker", self.plan.names["door"]), stub.live)

    def test_verdict_rejects_forced_or_interrupted_shutdown_with_correct_answer(self):
        stub, _, good = self.run_case()
        self.assertTrue(good["pass"])
        for patch_exit in ({"forced": True, "code": None}, {"forced": False, "code": 1}):
            record = copy.deepcopy(stub.door)
            record["exit"] = patch_exit
            self.assertEqual(classify(record, True), {"query": "passed", "shutdown": "not clean",
                                                     "teardown": "verified", "pass": False})
        record = copy.deepcopy(stub.door)
        del record["shutdown"]["finishedAt"]
        self.assertFalse(classify(record, True)["pass"])

    def test_runtime_fd_is_anonymous_and_receipts_reject_secret_material(self):
        with self.approval.open("rb") as file, self.assertRaisesRegex(Refused, "anonymous pipe"):
            read_pipe(file.fileno())
        incoming, outgoing = os.pipe()
        with os.fdopen(outgoing, "wb") as pipe:
            pipe.write(canonical({"api_token": "synthetic-api-token", "registry_pull": "synthetic-registry-password"}))
        try:
            self.assertEqual(read_pipe(incoming)["api_token"], "synthetic-api-token")
        finally:
            os.close(incoming)
        _, attempt = self.fixture()
        with self.assertRaisesRegex(Refused, "secret-pattern"):
            attempt.evidence("blocked", {"result": "secret-runtime-value"})
        with self.assertRaisesRegex(Refused, "secret-pattern"):
            attempt.evidence("blocked", {"result": 'masked "credential"'})

    def test_detached_cutoff_survives_main_sigkill_and_terminal_close(self):
        for kill_main in (True, False):
            with self.subTest(kill_main=kill_main):
                scratch = self.root / str(kill_main)
                scratch.mkdir()
                write_private(scratch / "manifest.json", manifest())
                journal = Journal(scratch / "state", self.plan, create=True)
                provider = Stub(self.plan, self.clock)
                attempt = Attempt(self.plan, journal, provider, self.clock.now, self.clock.sleep)
                attempt.prepare(self.files, "synthetic-door", "synthetic-leaf")
                journal.mark("object", attempt.stop_name, "temporarily_removed")
                provider.live.pop(("object", attempt.stop_name))
                write_private(scratch / "resources.json",
                              {kind + ":" + name: identity for (kind, name), identity in provider.live.items()})
                pid, master = pty.fork()
                watchdog = None
                if pid == 0:
                    os.execve(sys.executable, [sys.executable, "-B", str(HERE / "watch_fixture.py"), "main", str(scratch)],
                              LOCKDOWN_ENV)
                try:
                    ready, _, _ = select.select([master], [], [], 5)
                    self.assertTrue(ready)
                    message = os.read(master, 1024).decode()
                    self.assertTrue(message.startswith("ready "), message)
                    watchdog = int(message.split()[1])
                    self.assertNotEqual(os.getsid(watchdog), os.getsid(pid))
                    if kill_main:
                        os.kill(pid, signal.SIGKILL)
                    os.close(master)
                    master = -1
                    deadline = time.monotonic() + 7
                    receipt = scratch / "state" / "cutoff.json"
                    while time.monotonic() < deadline and not receipt.exists():
                        time.sleep(0.05)
                    self.assertTrue(json.loads(receipt.read_text())["cutoff_verified"])
                    remaining = json.loads((scratch / "resources.json").read_text())
                    self.assertIn("object:" + attempt.stop_name, remaining)
                    self.assertNotIn("worker:" + self.plan.names["door"], remaining)
                    self.assertNotIn("app:" + self.plan.names["app"], remaining)
                finally:
                    if master != -1:
                        os.close(master)
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    os.waitpid(pid, 0)
                    if watchdog is not None:
                        try:
                            os.kill(watchdog, signal.SIGTERM)
                        except ProcessLookupError:
                            pass


if __name__ == "__main__":
    unittest.main()
