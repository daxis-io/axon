import base64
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
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

import offline_test
from kit import main, protect_cleanup
from live import Cloud, HTTPFailure, configs, http, part_form, worker_metadata
from model import (
    APPROVALS, EXPECTED, FIXTURE, HERE, IMAGE_CONFIG, IMAGE_SOURCE, LOCKDOWN_ENV, SCAN, CredentialRejected,
    Journal, Plan, Refused, approval, canonical,
    consume_run, digest, write_private,
)
from run import Attempt, EvidenceReadExpired, classify, execute, read_evidence
from stage import stage, verify_workers
from watch import mac_alert, read_pipe, retry_cutoff, show_dialog, wait_until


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
                                           "build_commit": "c" * 40, "build_run": 100, "config_digest": IMAGE_CONFIG},
            "worker_commit": "b" * 40, "esbuild_sha256": digest(b"synthetic-esbuild"),
            "worker_sha256": {lane + ".js": digest(lane.encode()) for lane in ("stop", "leaf", "door")},
            "scan_sha256": SCAN, "fixture_sha256": {k: v["sha256"] for k, v in FIXTURE.items()},
            "wrangler": {"version": "4.177.0", "node": "22.19.0", "cli_sha256": "d" * 64}}


def exp(seconds):
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).isoformat()


def approved(plan, clock):
    return {"manifest_sha256": plan.digest, "owner": "test-owner", "approvals": sorted(APPROVALS),
            "diagnostic": False, "limits": {"attempts": 1, "cutoff_seconds": 600, "expected_usd": 1},
            "expires_at": exp(clock.now() + 5000), "token_expires_at": exp(clock.now() + 10800),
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

    def owned_identity(self, kind, name, identity):
        return self.identity(kind, name)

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
        if self.posts and ("app", self.plan.names["app"]) in self.live:
            return [{"id": "fixture-instance", "status": {"state": "stopped"}, "location": {"region": "fixture"}}]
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
        return {"usage": {"instances": 0, "vcpus": 0, "memory_mib": 0, "disk_mb": 0},
                "maximum": {"vcpus": 1, "memory_mib": 8192, "disk_mb": 16000}, "utilization": {}}

    def process_events(self, start, end):
        self.event("process-events")
        return [{"event": "exit", "role": "supervisor", "reason": "signal", "elapsed_ms": 10}]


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
                      "--wrangler", "/dummy", "--skopeo", "/dummy", "--esbuild", "/dummy"])
        self.assertFalse(state.exists())

    def test_exact_pinned_scan_worker_and_fixture_mismatches_refuse(self):
        inputs = self.root / "inputs"
        for folder in ("scan", "workers", "fixture"):
            (inputs / folder).mkdir(parents=True, exist_ok=True)
        image = self.plan.data["image"]
        write_private(inputs / "ballista-publish-receipt.json",
                      {"image": IMAGE_SOURCE, "manifest_digest": image["digest"], "config_digest": IMAGE_CONFIG,
                       "platform": "linux/amd64", "commit": image["build_commit"], "run_id": str(image["build_run"])})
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

    def test_standard_1_named_and_expanded_reply_and_wrong_size(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        app = {"name": self.plan.names["app"], "id": "app-id", "max_instances": 1,
               "scheduling_policy": "default", "durable_objects": {"namespace_id": "door-id"},
               "observability": {"logs": {"enabled": True}}}
        expanded = {"vcpu": 0.5, "memory_mib": 4096, "disk": {"size_mb": 8000}}
        for size, accepted in [
            ({"instance_type": "standard-1"}, True),
            (expanded, True),
            (dict(expanded, memory_mib=2048), False),
            (dict(expanded, instance_type="standard-2"), False),
            (dict(expanded, instance_type="standard-1", disk={"size_mb": 8192}), False),
        ]:
            with self.subTest(size=size), patch.object(cloud, "api", return_value={
                **app, "configuration": {"image": self.plan.image_ref, **size}
            }):
                if accepted:
                    self.assertEqual(cloud.ready("app-id", app)["id"], "app-id")
                else:
                    with self.assertRaisesRegex(Refused, "configuration mismatch"):
                        cloud.ready("app-id", app)

    def test_reviewed_image_config_pin_and_authenticated_raw_inspection(self):
        creds = {"api_token": "synthetic-token", "registry_pull": "synthetic-pull",
                 "ghcr_user": "test-user", "ghcr_pull": "synthetic-ghcr-token"}
        cloud = Cloud(self.plan, creds, self.root)
        cloud.skopeo = "/pinned/skopeo"
        raw_config = b'{"os":"linux","architecture":"amd64"}'
        good_pin = "sha256:" + digest(raw_config)
        manifest_data = manifest()
        manifest_data["image"]["config_digest"] = "sha256:" + "0" * 64
        write_private(self.manifest, manifest_data)
        with self.assertRaisesRegex(Refused, "image config pin"):
            Plan(self.manifest)

        for descriptor, blob, passes in [(good_pin, raw_config, True),
                                         ("sha256:" + "0" * 64, raw_config, False),
                                         (good_pin, b"wrong blob", False)]:
            with self.subTest(descriptor=descriptor, blob=blob):
                raw_manifest = canonical({"config": {"digest": descriptor}, "layers": []})
                self.plan.data["image"].update(config_digest=good_pin, digest="sha256:" + digest(raw_manifest))

                def inspect(args, *, pass_fds):
                    self.assertNotIn(creds["ghcr_pull"], args)
                    self.assertNotIn("--no-creds", args)
                    self.assertIn("--raw", args)
                    fd, = pass_fds
                    self.assertEqual(args[args.index("--authfile") + 1], f"/dev/fd/{fd}")
                    auth = json.loads(os.read(fd, 4096))["auths"]["ghcr.io"]["auth"]
                    self.assertEqual(base64.b64decode(auth), b"test-user:synthetic-ghcr-token")
                    return blob if "--config" in args else raw_manifest

                with patch.object(cloud, "command", side_effect=inspect):
                    if passes:
                        cloud.image_source()
                    else:
                        with self.assertRaisesRegex(Refused, "image config"):
                            cloud.image_source()

    def test_public_ghcr_inspect_and_copy_need_no_ghcr_credential(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        cloud.skopeo = "/pinned/skopeo"
        config = b'{"os":"linux","architecture":"amd64"}'
        pin = "sha256:" + digest(config)
        manifest = canonical({"config": {"digest": pin}, "layers": []})
        self.plan.data["image"].update(config_digest=pin, digest="sha256:" + digest(manifest))

        with patch.object(cloud, "command", side_effect=[manifest, config]) as command:
            cloud.image_source()
            self.assertEqual(command.call_count, 2)
            for args, kwargs in ((call.args[0], call.kwargs) for call in command.call_args_list):
                self.assertIn("--no-creds", args)
                self.assertEqual(kwargs["pass_fds"], ())

        def copy_image(args, *, pass_fds):
            self.assertIn("--src-no-creds", args)
            self.assertNotIn("--src-authfile", args)
            fd, = pass_fds
            self.assertEqual(args[args.index("--dest-authfile") + 1], f"/dev/fd/{fd}")
            auth = json.loads(os.read(fd, 4096))["auths"]["registry.cloudflare.com"]["auth"]
            self.assertEqual(base64.b64decode(auth), b"v1:synthetic-push-token")

        with patch.object(cloud, "mint_registry", return_value="synthetic-push-token") as mint, \
             patch.object(cloud, "command", side_effect=copy_image):
            self.assertEqual(cloud.create("image", self.plan.image_tag), self.plan.data["image"]["digest"])
            mint.assert_called_once_with()
            self.assertEqual(cloud.pull_refresh_at, 0)

    def test_publish_receipt_must_match_manifest_config_package_and_build(self):
        image = self.plan.data["image"]
        value = {"image": IMAGE_SOURCE, "manifest_digest": image["digest"], "config_digest": IMAGE_CONFIG,
                 "platform": "linux/amd64", "commit": image["build_commit"], "run_id": str(image["build_run"])}
        path = self.root / "ballista-publish-receipt.json"
        write_private(path, value)
        self.plan.verify_publish_receipt(path)
        for key in value:
            with self.subTest(key=key):
                write_private(path, {**value, key: "wrong"})
                with self.assertRaisesRegex(Refused, "publish receipt"):
                    self.plan.verify_publish_receipt(path)

    def test_stage_bundles_approved_git_blobs(self):
        scan = self.root / "scan-source"
        scan.mkdir()
        for name in SCAN:
            (scan / name).write_bytes(name.encode())
        esbuild = self.root / "fake-esbuild"
        esbuild.write_bytes(b"synthetic-esbuild")
        output = self.root / "staged"
        commit = self.plan.data["commit"]
        refs = []

        def git(command, ref):
            self.assertEqual(command, "show")
            self.assertTrue(ref.startswith(commit + ":"))
            refs.append(ref)
            return ("committed " + ref).encode()

        def bundle(args, *, cwd, **_):
            source = (cwd / args[1]).read_bytes()
            self.assertIn(("committed " + commit + ":").encode(), source)
            out = next(arg.removeprefix("--outfile=") for arg in args if arg.startswith("--outfile="))
            (cwd / out).write_bytes(source)
            return SimpleNamespace(returncode=0)

        with patch("stage.checkout_matches"), patch("stage.git", side_effect=git), \
             patch("stage.SCAN", {name: digest(name.encode()) for name in SCAN}), \
             patch("stage.subprocess.run", side_effect=bundle):
            stage(scan, esbuild, output, commit)
        self.assertIn(commit + ":qualification/ballista-hosted-workers/door.mjs", refs)
        pins = json.loads((output / "pins.json").read_bytes())
        self.assertEqual(pins["worker_commit"], commit)
        self.assertEqual(pins["worker_sha256"]["door.js"], digest((output / "workers/door.js").read_bytes()))

    def test_worker_provenance_rebuild_rejects_forged_bundle_hashes(self):
        inputs = self.root / "inputs-proof"
        inputs.mkdir()
        esbuild = self.root / "test-esbuild"
        esbuild.write_bytes(b"synthetic-esbuild")
        keys = ("worker_commit", "esbuild_sha256", "worker_sha256", "scan_sha256", "fixture_sha256")
        pins = {key: self.plan.data[key] for key in keys}
        write_private(inputs / "pins.json", pins)

        def rebuild(_scan, _esbuild, destination, commit):
            self.assertEqual(commit, pins["worker_commit"])
            destination.mkdir()
            write_private(destination / "pins.json", {**pins, "worker_sha256": {"door.js": digest(b"real bytes")}})

        with patch("stage.stage", side_effect=rebuild):
            with self.assertRaisesRegex(Refused, "approved commit rebuild"):
                verify_workers(self.plan, inputs, esbuild)
        with patch("stage.stage", side_effect=lambda _s, _e, d, _c: (d.mkdir(), write_private(d / "pins.json", pins))):
            verify_workers(self.plan, inputs, esbuild)
        write_private(inputs / "pins.json", {**pins, "worker_commit": "0" * 40})
        with self.assertRaisesRegex(Refused, "staged Worker provenance"):
            verify_workers(self.plan, inputs, esbuild)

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
                "maximum": {"vcpus": 1, "memory_mib": 5000, "disk_mb": 8000},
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

    def test_registry_paginates_and_refreshes_pull_only_after_expiry(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        pages = [
            (b'{"repositories":{"first":["attempt"]}}', {"link": '</v2/_catalog?last=first%2Btag&n=2>; type="application/json"; rel="prev next"'}),
            (b'{"repositories":{"second":["attempt"]}}', {"link": '/v2/_catalog?page_token=abc; rel=next'}),
            (b'{"repositories":{"first":["extra"]}}', {}),
        ]
        with patch.object(cloud, "registry", side_effect=pages) as registry:
            self.assertEqual(cloud.registry_catalog(), {"first": {"attempt", "extra"}, "second": {"attempt"}})
            self.assertEqual([call.args[1] for call in registry.call_args_list],
                             ["_catalog?tags=true", "_catalog?last=first%2Btag&n=2&tags=true",
                              "_catalog?page_token=abc&tags=true"])
        cloud.pull_refresh_at = 20
        with patch("live.time.monotonic", return_value=30), \
             patch.object(cloud, "mint_registry", return_value="fresh-pull-password") as mint, \
             patch("live.http", return_value=(b"", {})) as http:
            cloud.registry("HEAD", "test")
            mint.assert_called_once_with(("pull",))
            header = http.call_args.kwargs["headers"]["Authorization"].split()[1]
            self.assertEqual(base64.b64decode(header), b"v1:fresh-pull-password")
        with patch("live.time.monotonic", return_value=35), \
             patch.object(cloud, "mint_registry", return_value="second-pull-password") as mint, \
             patch("live.http", side_effect=[HTTPFailure("HEAD", "/v2/test", 401), (b"", {})]) as http:
            cloud.registry("HEAD", "test")
            self.assertEqual(http.call_count, 2)
            mint.assert_called_once_with(("pull",))

    def test_replacement_token_only_for_cleanup_on_approved_account(self):
        cloud = Cloud(self.plan, {"api_token": "synthetic-token", "registry_pull": "synthetic-pull"}, self.root)
        token = {"status": "active", "id": "c" * 32}
        now = self.clock.now() + 12000
        resources = {"com.cloudflare.api.account." + self.plan.account: "*"}
        policy = {"expires_on": exp(now + 2000), "policies": [{"effect": "allow", "resources": resources,
                   "permission_groups": [{"id": self.owner["token_permissions"][0]}]}]}
        with patch.object(cloud, "api", side_effect=lambda _m, path: token if path == "/tokens/verify" else policy):
            self.assertEqual(cloud.verify_token(self.owner, now, cleanup=True)[0], token["id"])
            with self.assertRaisesRegex(Refused, "identity"):
                cloud.verify_token(self.owner, now)
            resources["com.cloudflare.api.account." + "f" * 32] = "*"
            with self.assertRaisesRegex(Refused, "scope differs"):
                cloud.verify_token(self.owner, now, cleanup=True)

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

    def test_stop_proof_refuses_even_a_terminal_instance_in_a_new_app(self):
        stub, attempt = self.fixture()
        attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
        with patch.object(stub, "instances", return_value=[{"status": {"state": "stopped"}}]):
            with self.assertRaisesRegex(Refused, "STOP proof found instance history"):
                attempt.stop_proof("test-attempt-id", "secret-runtime-value")
        self.assertNotIn("stop_proof_passed", attempt.journal.read()["events"])
        self.assertEqual(stub.posts, 0)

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
        self.clock.value += 12_000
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
        app = stub.calls.index("delete:app:" + self.plan.names["app"])
        door = stub.calls.index("delete:worker:" + self.plan.names["door"])
        self.assertLess(app, door)
        self.assertEqual(stub.calls[door + 1], "instances")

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

    def test_cutoff_retries_delete_and_network_outage_after_deadline_or_sleep(self):
        for fault in ("delete", "network"):
            with self.subTest(fault=fault):
                stub, attempt = self.fixture()
                attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
                original_delete, original_identity = stub.delete, stub.identity
                app = self.plan.names["app"]
                deadline = self.clock.now() + 3
                recovery = deadline + 190
                expires = deadline + 500
                alerts = []

                def identity(kind, name):
                    if fault == "network" and self.clock.now() < recovery:
                        raise Refused("network down")
                    return original_identity(kind, name)

                def delete(kind, name, owned):
                    if fault == "delete" and kind == "app" and self.clock.now() < recovery:
                        raise Refused("app delete unavailable")
                    original_delete(kind, name, owned)

                def sleep(seconds):
                    self.clock.sleep(seconds)
                    if self.clock.now() < deadline:
                        self.clock.sleep(75)  # Wall clock advances while the Mac sleeps.

                with patch.object(stub, "identity", side_effect=identity), patch.object(stub, "delete", side_effect=delete):
                    wait_until(deadline, lambda: retry_cutoff(lambda: attempt.cleanup(cutoff=True), alerts.append,
                               expires=expires, cancelled=lambda: self.clock.now() >= expires,
                               wall=self.clock.now, sleep=sleep), wall=self.clock.now, monotonic=lambda: 0,
                               sleep=sleep)
                self.assertNotIn(("app", app), stub.live)
                self.assertNotIn(("worker", self.plan.names["door"]), stub.live)
                self.assertGreaterEqual(len(alerts), 2)
                self.assertEqual(stub.posts, 0)

    def test_cutoff_isolates_malformed_stop_app_and_door_replies(self):
        for cutoff in (True, False):
            for malformed in ("stop", "app", "door"):
                with self.subTest(malformed=malformed, cutoff=cutoff):
                    stub, attempt = self.fixture()
                    attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
                    app, door = self.plan.names["app"], self.plan.names["door"]
                    original = stub.identity
                    def identity(kind, name):
                        if (kind, name) == {"stop": ("object", attempt.stop_name),
                                            "app": ("app", app), "door": ("worker", door)}[malformed]:
                            raise KeyError("malformed_reply")
                        return original(kind, name)
                    with patch.object(stub, "identity", side_effect=identity):
                        receipt = attempt.cleanup(cutoff=cutoff)
                    self.assertTrue(receipt["errors"])
                    self.assertEqual(("app", app) in stub.live, malformed == "app")
                    self.assertEqual(("worker", door) in stub.live, malformed in ("app", "door"))
                    self.assertNotIn("malformed_reply", repr(receipt))

    def test_own_polls_for_created_object_and_fails_on_changed_bytes(self):
        stub, attempt = self.fixture()
        key = attempt.stop_name
        value = self.plan.stop_body
        original = stub.identity
        delayed = iter([True, True, False])

        def read(kind, name):
            if kind == "object" and original(kind, name) is not None and next(delayed, False):
                return None
            return original(kind, name)

        with patch.object(stub, "identity", side_effect=read):
            started = self.clock.now()
            self.assertEqual(attempt.own("object", key, value), digest(value))
            self.assertEqual(self.clock.now() - started, 2)

        stub, attempt = self.fixture()
        created = stub.create

        def different(kind, name, payload):
            identity = created(kind, name, payload)
            stub.live[kind, name] = "replacement"
            return identity

        with patch.object(stub, "create", side_effect=different):
            with self.assertRaisesRegex(Refused, "changed identity"):
                attempt.own("object", attempt.stop_name, value)

    def test_cutoff_polls_exact_app_and_accepts_only_known_inactive_instances(self):
        stub, attempt = self.fixture()
        attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
        app = self.plan.names["app"]
        original = stub.owned_identity
        stale = iter(["still listed"] * 3)
        lookups = []

        def observe(kind, name, owned):
            lookups.append((kind, name, owned))
            if kind == "app" and (kind, name) not in stub.live and next(stale, None):
                return owned
            return original(kind, name, owned)

        with patch.object(stub, "owned_identity", side_effect=observe), \
             patch.object(stub, "instances", return_value=[{"status": {"state": "unknown"}}]):
            self.assertFalse(attempt.cleanup(cutoff=True)["cost_verified"])
        self.assertEqual(sum(kind == "app" for kind, _, _ in lookups), 5)
        self.assertIn(("worker", self.plan.names["door"]), stub.live)
        for state in ("stopped", "inactive"):
            with patch.object(stub, "instances", return_value=[{"status": {"state": state}}]):
                self.assertTrue(attempt.cleanup(cutoff=True)["cost_verified"])

    def test_cloudflare_http_classifies_401_and_403_for_cutoff(self):
        for host, status, error in (
            ("api.cloudflare.com", 401, CredentialRejected),
            ("api.cloudflare.com", 403, CredentialRejected),
            ("api.cloudflare.com", 429, HTTPFailure),
            ("api.cloudflare.com", 503, HTTPFailure),
            ("registry.cloudflare.com", 401, HTTPFailure),
            ("registry.cloudflare.com", 403, HTTPFailure),
        ):
            with self.subTest(host=host, status=status), \
                 patch("live.ssl.create_default_context"), patch("http.client.HTTPSConnection") as connection:
                reply = connection.return_value.getresponse.return_value
                reply.status = status
                reply.read.return_value = b""
                with self.assertRaises(error):
                    http(host, "DELETE", "/example")
                connection.return_value.close.assert_called_once()

    def test_cutoff_recovers_after_single_401_or_403(self):
        for status, lane in ((401, "app"), (403, "app"), (403, "STOP")):
            with self.subTest(status=status, lane=lane):
                stub, attempt = self.fixture()
                attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
                app = self.plan.names["app"]
                app_key = ("app", app)
                door_key = ("worker", self.plan.names["door"])
                stub.live.pop(("object", attempt.stop_name))
                stub.stopped = False
                attempt.journal.mark("object", attempt.stop_name, "temporarily_removed")
                original_delete, original_lookup = stub.delete, stub.identity
                app_failures, stop_failures, times, alerts = [], [], [], []

                def delete(kind, name, identity):
                    if (kind, name) == app_key and not app_failures:
                        app_failures.append(status)
                        if lane == "app":
                            raise CredentialRejected(f"HTTP {status}")
                        raise Refused("Temporary app deletion failure (HTTP 503)")
                    original_delete(kind, name, identity)

                def lookup(kind, name):
                    if lane == "STOP" and (kind, name) == ("object", attempt.stop_name) and not stop_failures:
                        stop_failures.append(status)
                        raise CredentialRejected(f"HTTP {status}")
                    return original_lookup(kind, name)

                def cycle():
                    times.append(self.clock.now())
                    return attempt.cleanup(cutoff=True)

                expires = self.clock.now() + 125
                with patch.object(stub, "delete", side_effect=delete), patch.object(stub, "identity", side_effect=lookup):
                    retry_cutoff(cycle, alerts.append, expires=expires, cancelled=lambda: self.clock.now() > expires,
                                 wall=self.clock.now, sleep=self.clock.sleep)
                self.assertNotIn(app_key, stub.live)
                self.assertNotIn(door_key, stub.live)
                self.assertTrue(stub.stopped)
                self.assertEqual(len(times), 2)
                self.assertEqual(times[1] - times[0], 60)
                self.assertTrue(any("replacement token" in a for a in alerts))

    def test_app_delete_failure_keeps_door_alarm_and_still_restores_stop(self):
        for cutoff in (True, False):
            with self.subTest(cutoff=cutoff):
                stub, attempt = self.fixture()
                attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
                stub.live.pop(("object", attempt.stop_name))
                stub.stopped = False
                attempt.journal.mark("object", attempt.stop_name, "temporarily_removed")
                app = self.plan.names["app"]
                door = self.plan.names["door"]
                stub.fail = "delete:app:" + app
                result = attempt.cleanup(cutoff=cutoff)
                self.assertTrue(stub.stopped)
                self.assertIn(("app", app), stub.live)
                self.assertIn(("worker", door), stub.live)
                self.assertTrue(any(door in step for step in result["manual"]))
                self.assertTrue(any("retained" in error and door in error for error in result["errors"]))
                attempt.cleanup(cutoff=cutoff)
                self.assertNotIn(("app", app), stub.live)
                self.assertNotIn(("worker", door), stub.live)

    def test_run_requires_two_hours_of_token_after_cutoff(self):
        now = self.clock.now()
        for expiry, allowed in ((now + 600 + 7199, False), (now + 600 + 7200, True)):
            with self.subTest(expiry=expiry):
                write_private(self.approval, {**self.owner, "token_expires_at": exp(expiry)})
                if allowed:
                    approval(self.approval, self.plan, now)
                else:
                    with self.assertRaisesRegex(Refused, "two hours after cutoff"):
                        approval(self.approval, self.plan, now)
                    approval(self.approval, self.plan, now, cleanup=True)

    def test_cutoff_alerts_without_api_retries_after_expiry(self):
        for rejected in (False, True):
            with self.subTest(rejected=rejected):
                expiry = self.clock.now() + (125 if rejected else 5)
                alerts, calls = [], []
                stub, attempt = self.fixture()
                attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
                original = stub.identity

                def identity(kind, name):
                    if kind != "app":
                        return original(kind, name)
                    if rejected:
                        raise CredentialRejected("Cloudflare rejected the account token (HTTP 401)")
                    raise Refused("network down")

                def cycle():
                    calls.append(self.clock.now())
                    return attempt.cleanup(cutoff=True)

                with patch.object(stub, "identity", side_effect=identity):
                    retry_cutoff(cycle, alerts.append, expires=expiry,
                                 cancelled=lambda: self.clock.now() >= expiry + 125,
                                 wall=self.clock.now, sleep=self.clock.sleep)
                self.assertEqual(len(calls), 3 if rejected else 2)
                self.assertTrue(all(t < expiry for t in calls))
                self.assertGreaterEqual(len([a for a in alerts if "replacement token" in a]), 2)

    def test_cutoff_stops_alerting_after_owned_cleanup_with_unrelated_inventory_change(self):
        stub, attempt = self.fixture()
        attempt.journal.event("saved_baseline", baseline=stub.inventory())
        attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
        self.assertFalse(attempt.cutoff_complete())
        self.assertFalse(attempt.cleanup()["pending"])
        stub.live["worker", "unrelated"] = "unrelated-id"
        self.assertFalse(attempt.verify()["verified"])

        action, alert = Mock(), Mock()
        retry_cutoff(action, alert, expires=self.clock.now(), cancelled=attempt.cutoff_complete,
                     wall=self.clock.now, sleep=self.clock.sleep)
        action.assert_not_called()
        alert.assert_not_called()

    def test_mac_alert_survives_without_blocking_or_stacking_dialogs(self):
        first, second = Mock(), Mock()
        first.poll.return_value = None
        with patch("watch.subprocess.Popen", side_effect=[first, second]) as launch:
            fallback = self.root / "cutoff-alert.json"
            shown = mac_alert("Use the dashboard", fallback=fallback)
            self.assertIs(shown, first)
            args = launch.call_args.args[0]
            self.assertEqual(args[-2:], [str(fallback), "Use the dashboard"])
            self.assertTrue(launch.call_args.kwargs["start_new_session"])
            self.assertIs(mac_alert("Still unresolved", shown, fallback=fallback), first)
            launch.assert_called_once()
            with patch("watch.os.killpg") as kill:
                self.assertIs(mac_alert("Remaining resources", shown, fallback=fallback, replace=True), second)
                kill.assert_called_once_with(first.pid, signal.SIGTERM)

    def test_mac_dialog_nonzero_exit_saves_fallback(self):
        fallback = self.root / "cutoff-alert.json"
        with patch("watch.subprocess.run", side_effect=subprocess.CalledProcessError(1, "osascript")) as run:
            show_dialog(fallback, "Use teardown")
        self.assertNotIn("giving up", run.call_args.args[0][2])
        self.assertEqual(json.loads(fallback.read_text()), {"message": "Use teardown", "shown": False})

    def test_second_interrupt_does_not_abort_cleanup(self):
        stub, attempt = self.fixture()
        original = stub.delete

        def delete(kind, name, owned):
            os.kill(os.getpid(), signal.SIGINT)
            os.kill(os.getpid(), signal.SIGTERM)
            original(kind, name, owned)

        def interrupt(_):
            raise KeyboardInterrupt()

        with patch.object(stub, "delete", side_effect=delete):
            result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                             interrupt, lambda _: None, protect_cleanup)
        self.assertEqual(result["teardown"], "verified")
        self.assertIn("operator interrupted the run", result["errors"])
        self.assertIn("delete:app:" + self.plan.names["app"], stub.calls)
        self.assertEqual(stub.posts, 0)

    def test_each_bad_evidence_read_preserves_the_door_record_and_cleans_up(self):
        malformed = {"instances": [{"id": "missing-status"}], "usage": {"usage": {}},
                     "inventory": {"worker": {}}, "process_events": [{"event": "missing-fields"}]}
        for name, missing_fields in {**malformed, "verification": malformed["inventory"]}.items():
            for fault in ("null", "wrong type", "missing field", "error", "timeout"):
                with self.subTest(name=name, fault=fault):
                    stub, attempt = self.fixture()
                    method = "inventory" if name == "verification" else name
                    original = getattr(stub, method)
                    injected = False

                    def read(*args):
                        nonlocal injected
                        if not injected and stub.posts and (name != "verification" or not stub.live):
                            self.assertTrue((attempt.journal.dir / "door-record.json").exists())
                            injected = True
                            if fault == "timeout":
                                raise TimeoutError("secret-runtime-value")
                            if fault == "error":
                                raise TypeError("secret-runtime-value")
                            return {"null": None, "wrong type": 42, "missing field": missing_fields}[fault]
                        return original(*args)

                    with patch.object(stub, method, side_effect=read):
                        result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                                         lambda x: x, lambda _: None)
                    self.assertTrue(injected)
                    self.assertEqual(result["outcome"], "query correct, evidence incomplete")
                    self.assertEqual(result["query"], "passed")
                    self.assertEqual(result["pass"], name != "verification")
                    self.assertEqual(result["teardown"], "not verified" if name == "verification" else "verified")
                    self.assertEqual(result["missing"], [name])
                    self.assertEqual(stub.posts, 1)
                    self.assertFalse(stub.live)
                    self.assertEqual(json.loads((attempt.journal.dir / "door-record.json").read_text()), stub.door)
                    snapshot = (attempt.journal.dir / "before-delete.json").read_bytes()
                    self.assertNotIn(b"secret-runtime-value", snapshot)
                    bundle = json.loads(snapshot)
                    self.assertEqual(set(bundle["evidence"]), set(malformed) - {name})
                    if name == "verification":
                        self.assertEqual(bundle["missing"], [])
                        self.assertEqual(result["missing_reasons"][name], "read or save failed")
                    else:
                        self.assertEqual(bundle["missing"], [name])
                        reasons = {"error": "read failed", "timeout": "read timed out"}
                        self.assertEqual(bundle["missing_reasons"][name], reasons.get(fault, "reply missing or malformed"))

    def test_snapshot_preserves_the_door_record_when_first_write_fails(self):
        stub, attempt = self.fixture()
        save = attempt.evidence

        def fail_first(name, value):
            if name == "door-record":
                raise OSError("transient local write failure")
            save(name, value)

        with patch.object(attempt, "evidence", side_effect=fail_first):
            result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                             lambda x: x, lambda _: None)
        self.assertEqual(result["outcome"], "query correct, evidence incomplete")
        self.assertTrue(result["pass"])
        self.assertEqual(result["missing"], ["door-record.json"])
        self.assertEqual(result["teardown"], "verified")
        self.assertEqual(json.loads((attempt.journal.dir / "before-delete.json").read_text())["door"], stub.door)
        self.assertFalse(stub.live)

    def test_stalled_optional_read_times_out_and_other_evidence_and_cleanup_proceed(self):
        stub, attempt = self.fixture()
        def stalled(*_):
            time.sleep(30)

        started = time.monotonic()
        with patch.object(stub, "process_events", side_effect=stalled), patch("run.EVIDENCE_READ_SECONDS", 0.05):
            result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                             lambda x: x, lambda _: None)
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual(result["missing_reasons"], {"process_events": "read timed out",
                                                     "process_events_after_teardown": "read timed out"})
        self.assertTrue(result["pass"])
        self.assertEqual(result["teardown"], "verified")
        self.assertFalse(stub.live)

    def test_slow_evidence_read_can_finish_near_fifteen_seconds(self):
        def slow_inventory():
            for _ in range(4):
                time.sleep(0.65)
            return "inventory"

        self.assertEqual(read_evidence(slow_inventory), "inventory")
        self.assertEqual(read_evidence(lambda: (time.sleep(14), "late reply")[1]), "late reply")
        with self.assertRaises(EvidenceReadExpired):
            read_evidence(lambda: time.sleep(1), 0.05)

    def test_empty_or_unlocated_instances_are_missing_placement(self):
        for instances in ([], [{"id": "unlocated", "status": {"state": "stopped"}}]):
            with self.subTest(instances=instances):
                stub, attempt = self.fixture()
                original = stub.instances

                def read(app_id):
                    if stub.posts and ("app", self.plan.names["app"]) in stub.live:
                        return instances
                    return original(app_id)

                with patch.object(stub, "instances", side_effect=read):
                    result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                                     lambda x: x, lambda _: None)
                self.assertTrue(result["pass"])
                self.assertEqual(result["missing"], ["placement"])

    def test_telemetry_that_arrives_after_teardown_has_a_separate_record(self):
        stub, attempt = self.fixture()
        original = stub.process_events

        def delayed(*args):
            return [] if stub.live else original(*args)

        with patch.object(stub, "process_events", side_effect=delayed):
            result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                             lambda x: x, lambda _: None)
        self.assertTrue(result["pass"])
        self.assertEqual(result["missing"], ["process_events"])
        late = json.loads((attempt.journal.dir / "after-teardown.json").read_text())
        self.assertEqual(late["phase"], "after_teardown")
        self.assertEqual(late["process_events"][0]["event"], "exit")
        self.assertIsNone(late["missing_reason"])

    def test_each_required_door_field_missing_fails(self):
        for field, missing in (("answer", "saved_answer"), ("one_receipt", "scan_receipts"),
                               ("startAt", "start_time"), ("exit", "process_exit"), ("shutdown", "shutdown")):
            with self.subTest(field=field):
                stub, attempt = self.fixture()
                original = attempt.query

                def partial(*args):
                    record = original(*args)
                    if field == "one_receipt":
                        del record["scans"][0]["receipt"]
                        return record
                    return {key: value for key, value in record.items() if key != field}

                with patch.object(attempt, "query", side_effect=partial):
                    result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                                     lambda x: x, lambda _: None)
                self.assertFalse(result["pass"])
                self.assertEqual(result["teardown"], "verified")
                self.assertEqual(result["required_missing"], [missing])

    def test_run_fails_when_neither_file_can_save_the_door_record(self):
        stub, attempt = self.fixture()
        original = attempt.evidence

        def fail_door_writes(name, value):
            if name in ("door-record", "before-delete"):
                raise OSError("fixture cannot save door record")
            original(name, value)

        with patch.object(attempt, "evidence", side_effect=fail_door_writes):
            result = execute(attempt, self.files, self.owner, "secret-runtime-value", "secret-leaf-value",
                             lambda x: x, lambda _: None)
        self.assertEqual(result["query"], "passed")
        self.assertFalse(result["pass"])
        self.assertEqual(result["required_missing"], ["door_record"])
        self.assertEqual(result["teardown"], "verified")

    def test_teardown_waits_for_stopping_instance_before_removing_other_items(self):
        stub, attempt = self.fixture()
        attempt.prepare(self.files, "secret-runtime-value", "secret-leaf-value")
        replies = [[{"id": "instance-one", "status": {"state": "stopping"}}],
                   [{"id": "instance-one", "status": {"state": "stopped"}}]]
        with patch.object(stub, "instances", side_effect=replies) as instances:
            result = attempt.cleanup()
        self.assertEqual(instances.call_count, 2)
        self.assertEqual(result["pending"], [])
        self.assertFalse(stub.live)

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
                write_private(scratch / "approval.json", approved(self.plan, SimpleNamespace(now=time.time)))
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
                    while time.monotonic() < deadline:
                        if receipt.exists() and json.loads(receipt.read_text())["cutoff_verified"]:
                            break
                        time.sleep(0.05)
                    self.assertTrue(json.loads(receipt.read_text())["cutoff_verified"])
                    alert = json.loads((scratch / "alert.json").read_text())["text"]
                    self.assertIn("Cloudflare dashboard", alert)
                    self.assertIn("identity-" + self.plan.names["app"], alert)
                    self.assertIn("identity-" + self.plan.names["door"], alert)
                    final = scratch / "final-alert.json"
                    while time.monotonic() < deadline and not final.exists():
                        time.sleep(0.05)
                    notice = json.loads(final.read_text())["text"]
                    self.assertIn("teardown", notice)
                    self.assertIn(self.plan.names["leaf"], notice)
                    self.assertIn(self.plan.names["tables"], notice)
                    self.assertIn(self.plan.image_tag, notice)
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
