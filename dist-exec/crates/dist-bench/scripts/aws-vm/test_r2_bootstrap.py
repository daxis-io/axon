import importlib.util
import json
import os
import tempfile
import time
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("bootstrap", Path(__file__).with_name("r2-bootstrap.py"))
bootstrap = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bootstrap)


class BootstrapTest(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.boot_path = self.root / "boot_id"
        self.boot = "00000000-0000-0000-0000-000000000001"
        self.nonce = "a" * 32
        self.instance = "i-0123456789abcdef0"
        self.boot_path.write_text(self.boot)
        stack.enter_context(patch.object(bootstrap, "RUN", self.root))
        stack.enter_context(patch.object(bootstrap, "BOOT_ID", self.boot_path))
        self.mounts = self.root / "mountinfo"
        self.mounts.write_text(f"1 0 0:1 / {self.root} rw - tmpfs tmpfs rw\n")
        stack.enter_context(patch.object(bootstrap, "MOUNTS", self.mounts))
        stack.enter_context(patch.object(os, "geteuid", return_value=0))
        self.uid = 0
        real_fstat = os.fstat

        def fstat(fd):
            metadata = list(real_fstat(fd))
            metadata[4:6] = [self.uid, 0]
            return os.stat_result(metadata)

        stack.enter_context(patch.object(os, "fstat", side_effect=fstat))
        self.payload = {
            "instance_id": self.instance, "boot_id": self.boot, "nonce": self.nonce,
            "expires_unix": int(time.time()) + 3600,
            "env": {
                "AWS_ACCESS_KEY_ID": "fixture-key",
                "AWS_SECRET_ACCESS_KEY": "fixture-secret",
                "AWS_ENDPOINT_URL_S3": "https://" + "b" * 32 + ".r2.cloudflarestorage.com",
            },
        }
        self.path = self.root / f"axon-r2-{self.nonce}" / "credentials.json"

    def publish(self, mode=0o600, uid=0):
        self.uid = uid
        staged = self.root / "staged"
        staged.write_text(json.dumps(self.payload))
        staged.chmod(mode)
        staged.replace(self.path)

    def consume(self, on_wait):
        with patch.object(time, "sleep", side_effect=on_wait):
            return bootstrap.wait_for_credentials(
                self.instance, self.boot, self.nonce, int(time.time()) + 10,
            )

    def test_consumes_root_only_file_and_removes_handoff(self):
        self.assertEqual(self.consume(lambda _: self.publish()), self.payload["env"])
        self.assertFalse(self.path.parent.exists())

    def test_rejects_wrong_binding_expiry_and_file_identity(self):
        for changes, mode, uid in [
            ({"boot_id": "different"}, 0o600, 0),
            ({"nonce": "different"}, 0o600, 0),
            ({"instance_id": "different"}, 0o600, 0),
            ({"expires_unix": 0}, 0o600, 0),
            ({}, 0o644, 0),
            ({}, 0o600, 501),
        ]:
            with self.subTest(changes=changes, mode=mode, uid=uid):
                saved = self.payload.copy()

                def deliver(_):
                    self.payload.update(changes)
                    self.publish(mode, uid)

                with self.assertRaises(ValueError):
                    self.consume(deliver)
                self.assertFalse(self.path.parent.exists())
                self.payload = saved

        other = self.root / "original"
        other.write_text("untouched")
        with self.assertRaises(OSError):
            self.consume(lambda _: self.path.symlink_to(other))
        self.assertEqual(other.read_text(), "untouched")

    def test_expired_window_and_reboot_never_open_a_handoff(self):
        for boot, until in [(self.boot, int(time.time()) - 1), ("new-boot", int(time.time()) + 10)]:
            with self.subTest(boot=boot, until=until), self.assertRaises(ValueError):
                bootstrap.wait_for_credentials(self.instance, boot, self.nonce, until)
            self.assertFalse(self.path.parent.exists())

        with patch.object(time, "monotonic", side_effect=[0, 11]), self.assertRaises(TimeoutError):
            bootstrap.wait_for_credentials(self.instance, self.boot, self.nonce, int(time.time()) + 10)
        self.assertFalse(self.path.parent.exists())

        self.mounts.write_text(f"1 0 0:1 / {self.root} rw - ext4 ext4 rw\n")
        with self.assertRaises(ValueError):
            self.consume(lambda _: self.fail("opened a handoff outside tmpfs"))
        self.assertFalse(self.path.parent.exists())


if __name__ == "__main__":
    unittest.main()
