"""Execute the real CLI over scripted connections, with real PTYs and subprocesses."""

import datetime as dt
import errno
import json
import os
from pathlib import Path
import pty
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import termios
import time
from types import SimpleNamespace
import unittest

from connection_fixture import CONFIG_DIGEST, IMAGE_DIGEST, PULL, SCAN_BYTES, TOKEN, encode, sha
from model import EXPECTED, HERE, IMAGE_SOURCE, ROOT, SETUP, WORKERS
from test_kit import approved, manifest


FIXTURE = HERE / "connection_fixture.py"
CLEAN_ENV = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LC_ALL": "C",
             "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}


class CliConnectionTests(unittest.TestCase):
    def checked(self, argv, cwd):
        result = subprocess.run(argv, cwd=cwd, env=CLEAN_ENV, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def prepare(self, mode, *, through_link=False):
        parent = None
        if through_link:
            real = tempfile.TemporaryDirectory()
            self.addCleanup(real.cleanup)
            real_dir = Path(real.name)
            target = real_dir / "actual"
            target.mkdir()
            parent = real_dir / "linked"
            parent.symlink_to(target.resolve(), target_is_directory=True)
        tmp = tempfile.TemporaryDirectory(dir=parent)
        self.addCleanup(tmp.cleanup)
        self.root = root = Path(tmp.name).resolve()
        self.addCleanup(self.stop_test_children)
        repo = root / "repo"
        for source, suffixes in ((HERE, {".py", ".mjs"}), (WORKERS, {".mjs", ".toml"})):
            target = repo / source.relative_to(ROOT)
            target.mkdir(parents=True)
            for path in source.iterdir():
                if path.is_file() and path.suffix in suffixes:
                    shutil.copyfile(path, target / path.name)
        shutil.copytree(SETUP, repo / SETUP.relative_to(ROOT))
        for name in ("qualification/offline-width-one-worker-bridge/wire.mjs",
                     "dist-exec/crates/front-door/worker/src/lib.js",
                     "dist-exec/crates/front-door/worker/src/private-core.js"):
            target = repo / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / name, target)

        def git(*args):
            return self.checked(["/usr/bin/git", "-c", "core.hooksPath=/dev/null",
                                 "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", *args], repo)
        git("init", "-q")
        git("add", ".")
        git("commit", "-qm", "Temporary operator CLI fixture")
        commit = git("rev-parse", "HEAD")
        git("update-ref", "refs/remotes/origin/main", commit)

        for name in ("node", "esbuild", "skopeo", "caffeinate"):
            tool = root / name
            tool.write_text(f"#!{sys.executable}\n"
                            f"import os, sys\nos.execv(sys.executable, [sys.executable, '-B', "
                            f"{str(FIXTURE)!r}, 'tool', {str(root)!r}, {name!r}, *sys.argv[1:]])\n")
            tool.chmod(0o700)
        (root / "wrangler.js").write_text("// synthetic Wrangler entry point\n")
        scan = root / "scan"
        scan.mkdir()
        for name, data in SCAN_BYTES.items():
            (scan / name).write_bytes(data)
        self.checked([sys.executable, "-B", str(FIXTURE), str(root), "stage", "--scan-build", str(scan),
                      "--esbuild", str(root / "esbuild"), "--out", str(root / "inputs")], root)
        data = manifest()
        data.update(json.loads((root / "inputs/pins.json").read_bytes()))
        data["commit"] = commit
        data["image"] = {"source": IMAGE_SOURCE + "@" + IMAGE_DIGEST, "digest": IMAGE_DIGEST,
                         "config_digest": CONFIG_DIGEST, "build_commit": commit, "build_run": 101}
        data["wrangler"]["cli_sha256"] = sha((root / "wrangler.js").read_bytes())
        (root / "inputs/ballista-publish-receipt.json").write_bytes(encode(
            {"image": IMAGE_SOURCE, "manifest_digest": IMAGE_DIGEST, "config_digest": CONFIG_DIGEST,
             "platform": "linux/amd64", "commit": commit, "run_id": "101"}))
        self.manifest = root / "manifest.json"
        self.manifest.write_bytes(encode(data))
        digest = sha(self.manifest.read_bytes())
        self.confirmation = f"REMOVE STOP AND QUERY {digest} attempt-{data['run_id']}".encode()
        owner = approved(SimpleNamespace(digest=digest), SimpleNamespace(now=time.time))
        (root / "approval.json").write_bytes(encode(owner))
        (root / "approval.json").chmod(0o600)
        (root / "fixture.json").write_bytes(encode(
            {"mode": mode, "expires": (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=6)).isoformat(),
             "token_id": owner["token_id"], "permission": owner["token_permissions"][0],
             "account": data["account"], "expected": EXPECTED["output"]}))
        (root / "provider.json").write_bytes(encode(
            {"workers": {}, "uploads": [], "buckets": {}, "objects": {}, "images": [], "app": None,
             "answer": None, "app_reads": 0, "posts": 0, "calls": []}))

    def cli(self, command, *, kill_after_query=False):
        args = [sys.executable, "-B", str(FIXTURE), str(self.root), command,
                "--manifest", str(self.manifest), "--approval", str(self.root / "approval.json"),
                "--state", str(self.root / "state")]
        if command in ("preflight", "run"):
            for flag, path in (("inputs", "inputs"), ("node", "node"), ("wrangler", "wrangler.js"),
                               ("skopeo", "skopeo"), ("esbuild", "esbuild")):
                args.extend(["--" + flag, str(self.root / path)])
        pid, master = pty.fork()
        if pid == 0:
            os.execve(sys.executable, args, CLEAN_ENV)
        output = bytearray()
        prompts = [(b"Short-lived Cloudflare account API token:", TOKEN.encode(), True),
                   (b"Short-lived Cloudflare registry pull password:", PULL.encode(), True)]
        if command == "run":
            prompts.append((self.confirmation, self.confirmation, False))
        deadline = time.monotonic() + 25
        status = None
        try:
            while time.monotonic() < deadline:
                if kill_after_query and (self.root / "paused-after-query").exists():
                    os.kill(pid, signal.SIGKILL)
                    _, status = os.waitpid(pid, 0)
                    return os.waitstatus_to_exitcode(status), None
                if prompts:
                    marker, answer, hidden = prompts[0]
                    if marker in output and (not hidden or not termios.tcgetattr(master)[3] & termios.ECHO):
                        os.write(master, answer + b"\n")
                        prompts.pop(0)
                ready, _, _ = select.select([master], [], [], 0.03)
                if ready:
                    try:
                        data = os.read(master, 65536)
                    except OSError as exc:
                        if exc.errno != errno.EIO:
                            raise
                        data = b""
                    if not data:
                        _, status = os.waitpid(pid, 0)
                        break
                    output.extend(data)
            self.assertIsNotNone(status, output.decode(errors="replace"))
            self.assertNotIn(TOKEN.encode(), output)
            self.assertNotIn(PULL.encode(), output)
            decoded = output.decode()
            start = decoded.find("{")
            self.assertGreaterEqual(start, 0, decoded)
            return os.waitstatus_to_exitcode(status), json.JSONDecoder().raw_decode(decoded[start:])[0]
        finally:
            os.close(master)
            if status is None:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)

    def stop_test_children(self):
        journal = self.root / "state/run.json"
        pids = [json.loads(journal.read_text()).get("cutoff_pid")] if journal.exists() and (self.root / "power-alive").exists() else []
        for name in ("bridge-alive", "power-alive"):
            marker = self.root / name
            if marker.exists():
                pids.append(int(marker.read_text()))
        for pid in pids:
            if pid:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass

    def provider_state(self):
        return json.loads((self.root / "provider.json").read_bytes())

    def assert_no_resource_left(self):
        state = self.provider_state()
        self.assertEqual(state["posts"], 1)
        self.assertIsNone(state["app"])
        for key in ("workers", "buckets", "objects", "images"):
            self.assertFalse(state[key], key)
        for path in ("bridge-alive", "power-alive"):
            deadline = time.monotonic() + 4
            while (self.root / path).exists() and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertFalse((self.root / path).exists(), path)

    def test_real_cli_normal_run(self):
        self.prepare("normal", through_link=True)
        self.assertEqual(self.cli("preflight"), (0, {"app": {}, "bucket": {}, "image": {}, "worker": {}}))
        code, result = self.cli("run")
        self.assertEqual(code, 0, result)
        self.assertTrue(result["pass"])
        self.assertEqual(result["evidence"], "complete")
        self.assertTrue(self.provider_state()["door_already_saved"])
        self.assert_no_resource_left()

    def test_real_cli_killed_after_query_then_teardown_and_verify(self):
        self.prepare("kill")
        self.assertEqual(self.cli("run", kill_after_query=True), (-signal.SIGKILL, None))
        self.assertTrue((self.root / "state/door-record.json").exists())
        self.assertTrue(self.provider_state()["door_already_saved"])
        code, teardown = self.cli("teardown")
        self.assertEqual(code, 0)
        self.assertTrue(teardown["verified"])
        code, verified = self.cli("verify")
        self.assertEqual(code, 0)
        self.assertTrue(verified["verified"])
        self.assert_no_resource_left()

    def test_real_cli_ctrl_c_recovers_door_answer_before_deleting_worker(self):
        self.prepare("interrupt")
        code, result = self.cli("run")
        self.assertEqual(code, 1)
        self.assertEqual(result["query"], "passed")
        self.assertEqual(result["teardown"], "verified")
        self.assertIn("operator interrupted the run", result["errors"])
        self.assertTrue(json.loads((self.root / "state/door-record.json").read_bytes())["answer"]["ok"])
        calls = self.provider_state()["calls"]
        query = max(i for i, call in enumerate(calls) if call == ["127.0.0.1", "POST", "/v1/query"])
        app_delete = next(i for i, (_, method, path) in enumerate(calls)
                          if method == "DELETE" and "/containers/applications/" in path)
        door_delete = next(i for i, (_, method, path) in enumerate(calls)
                           if method == "DELETE" and path.endswith("-door-id"))
        recovery, = [i for i in range(query + 1, door_delete) if calls[i] == ["127.0.0.1", "GET", "/v1/query"]]
        self.assertLess(app_delete, recovery)
        self.assertLess(recovery, door_delete)
        self.assert_no_resource_left()

    def test_real_cli_null_telemetry_retains_evidence_and_cleans_up(self):
        self.prepare("telemetry")
        code, result = self.cli("run")
        self.assertEqual(code, 0)
        self.assertTrue(result["pass"])
        self.assertEqual(result["outcome"], "query correct, evidence incomplete")
        self.assertEqual(result["teardown"], "verified")
        self.assertEqual(result["missing"], ["process_events", "process_events_after_teardown"])
        snapshot = json.loads((self.root / "state/before-delete.json").read_bytes())
        self.assertTrue(snapshot["door"]["answer"]["ok"])
        self.assertEqual(json.loads((self.root / "state/door-record.json").read_bytes()), snapshot["door"])
        self.assert_no_resource_left()

    def test_real_cli_empty_telemetry_is_reported_but_still_passes(self):
        self.prepare("empty-telemetry")
        code, result = self.cli("run")
        self.assertEqual(code, 0, result)
        self.assertTrue(result["pass"])
        self.assertEqual(result["missing"], ["process_events", "process_events_after_teardown"])
        late = json.loads((self.root / "state/after-teardown.json").read_bytes())
        self.assertEqual(late["phase"], "after_teardown")
        self.assert_no_resource_left()
