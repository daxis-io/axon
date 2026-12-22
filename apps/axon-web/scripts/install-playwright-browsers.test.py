#!/usr/bin/env python3
"""Mocked regression for install-playwright-browsers.py: no apt, sudo, network or browsers."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HELPER = Path(__file__).with_name("install-playwright-browsers.py")
BROWSERS = ["chromium", "firefox", "webkit"]

# Stands in for node_modules/.bin/playwright. MOCK_MODE selects the failure to reproduce.
MOCK = r'''
import fcntl, json, os, signal, sys, time
from pathlib import Path

root, mode, args = Path(os.environ["MOCK_ROOT"]), os.environ["MOCK_MODE"], sys.argv[1:]

def record(name, *detail):
    with open(root / "events", "a") as events:
        events.write(json.dumps([name, *detail]) + "\n")

def signalled(*_):
    record("dependency-signalled")

if args[0] == "install-deps":
    signal.signal(signal.SIGTERM, signalled)
    record("deps", *args[1:])
    (root / "deps.pid").write_text(str(os.getpid()))
    if mode == "deps-stall":
        time.sleep(60)
    sys.exit(7 if mode == "deps-fail" else 0)

record("download", *args[1:])
if mode == "exhausted":
    sys.exit(9)
if mode in ("stall-with-lock", "fail-with-lock"):
    lock = open(root / "browser.lock", "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        record("lock-held-by-previous-attempt")
        sys.exit(1)
    if (root / "child.pid").exists():
        record("lock-acquired-on-retry")
        sys.exit(0)
    ready, child_ready = os.pipe()
    child = os.fork()
    if child == 0:
        # Inherits the lock and ignores SIGTERM, so it outlives its parent.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        os.write(child_ready, b"x")
        time.sleep(60)
        os._exit(0)
    os.read(ready, 1)
    (root / "child.pid").write_text(str(child))
    if mode == "fail-with-lock":
        os._exit(1)
    time.sleep(60)
if mode == "unreleasable":
    # A parent outside the group never reaps this member, so the group cannot empty.
    parent = os.fork()
    if parent == 0:
        if os.fork() == 0:
            time.sleep(60)
            os._exit(0)
        os.setsid()
        (root / "parent.pid").write_text(str(os.getpid()))
        time.sleep(60)
        os._exit(0)
    while not (root / "parent.pid").exists():
        time.sleep(0.01)
    os._exit(1)
'''


class InstallPlaywrightBrowsersTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.playwright = self.root / "playwright"
        self.playwright.write_text(f"#!{sys.executable}\n{MOCK}")
        self.playwright.chmod(0o755)

    def install(self, mode, *options):
        """Run the helper; its output goes to a file because survivors may keep it open."""
        with open(self.root / "output", "w") as output:
            result = subprocess.run(
                [sys.executable, HELPER, "--playwright", self.playwright, *options],
                env={**os.environ, "MOCK_ROOT": str(self.root), "MOCK_MODE": mode},
                stdout=output,
                stderr=subprocess.STDOUT,
                timeout=40,
            )
        return result.returncode, (self.root / "output").read_text()

    def events(self):
        return [json.loads(line) for line in (self.root / "events").read_text().splitlines()]

    def kill_later(self, name):
        pid = int((self.root / name).read_text())
        self.addCleanup(os.kill, pid, signal.SIGKILL)
        return pid

    def test_installs_dependencies_once_then_downloads_once(self):
        code, output = self.install("success")
        self.assertEqual(code, 0, output)
        self.assertEqual(self.events(), [["deps", *BROWSERS], ["download", *BROWSERS]])

    def test_dependency_failure_prevents_downloads(self):
        code, output = self.install("deps-fail")
        self.assertNotEqual(code, 0, output)
        self.assertEqual(self.events(), [["deps", *BROWSERS]])

    def test_dependency_deadline_prevents_downloads_and_sends_no_signal(self):
        code, output = self.install("deps-stall", "--deps-timeout", "2")
        dependency = self.kill_later("deps.pid")
        self.assertNotEqual(code, 0, output)
        os.kill(dependency, 0)
        self.assertEqual(self.events(), [["deps", *BROWSERS]])

    def assert_retry_follows_release(self, mode):
        # An unrelated process that looks like apt and holds its own lock must be left alone.
        sentinel = subprocess.Popen(
            ["apt-get", "-c", "import time; time.sleep(60)"],
            executable=sys.executable,
            start_new_session=True,
        )
        self.addCleanup(sentinel.wait)
        self.addCleanup(sentinel.kill)
        sentinel_lock = self.root / "lock-frontend"
        sentinel_lock.write_text("sentinel")

        code, output = self.install(mode, "--download-timeout", "2", "--stop-timeout", "2")
        self.assertEqual(code, 0, output)
        self.assertEqual(
            self.events(),
            [
                ["deps", *BROWSERS],
                ["download", *BROWSERS],
                ["download", *BROWSERS],
                ["lock-acquired-on-retry"],
            ],
        )
        with self.assertRaises(ProcessLookupError):
            os.kill(int((self.root / "child.pid").read_text()), 0)
        self.assertIsNone(sentinel.poll())
        self.assertEqual(sentinel_lock.read_text(), "sentinel")

    def test_stalled_attempt_releases_its_lock_before_the_retry(self):
        self.assert_retry_follows_release("stall-with-lock")

    def test_failed_attempt_with_a_surviving_child_is_released_before_the_retry(self):
        self.assert_retry_follows_release("fail-with-lock")

    def test_unreleased_attempt_fails_closed_without_a_retry(self):
        code, output = self.install("unreleasable", "--stop-timeout", "1")
        self.kill_later("parent.pid")
        self.assertNotEqual(code, 0, output)
        self.assertIn("not released", output)
        self.assertEqual(self.events(), [["deps", *BROWSERS], ["download", *BROWSERS]])

    def test_exhausted_downloads_stop_after_exactly_three_attempts(self):
        code, output = self.install("exhausted")
        self.assertNotEqual(code, 0, output)
        self.assertEqual(self.events(), [["deps", *BROWSERS]] + [["download", *BROWSERS]] * 3)


if __name__ == "__main__":
    unittest.main()
