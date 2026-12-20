"""Offline tests of the guest upload path with a stubbed AWS subprocess."""

import base64
import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

spec = importlib.util.spec_from_file_location("retain_attempts", Path(__file__).with_name("retain-attempts.py"))
upload = importlib.util.module_from_spec(spec)
spec.loader.exec_module(upload)


class RetainAttempts(unittest.TestCase):
    def setUp(self):
        directory = Path("/var/tmp") / f"axon-native-baseline.{uuid4().hex[:8]}"
        directory.mkdir(mode=0o700)
        self.addCleanup(shutil.rmtree, directory)
        boot = directory / "boot"
        boot.write_text("same-boot\n")
        self.enterContext(patch.object(upload, "BOOT_ID", boot))
        self.attempts = directory / "attempts.json"
        self.body = b'{"attempts":[{"query_only_us":42,"digest_us":3,"stream_wall_us":50}]}'
        self.attempts.write_bytes(self.body)
        self.attempts.chmod(0o600)
        digest = hashlib.sha256(self.body)
        self.checksum = base64.b64encode(digest.digest()).decode("ascii")
        self.args = (
            "same-boot", "123456789012", "private-staging", "outputs/native-baseline/test/attempts.json",
            str(self.attempts), digest.hexdigest(),
        )
        self.aws = self.enterContext(patch.object(upload.subprocess, "run"))

    def test_retains_the_native_bytes_using_only_instance_auth(self):
        def put(command, **kwargs):
            fd, = kwargs["pass_fds"]
            self.assertEqual(command, [
                "aws", "--region", "us-east-2", "--output", "json", "s3api", "put-object",
                "--bucket", self.args[2], "--expected-bucket-owner", self.args[1], "--key", self.args[3],
                "--if-none-match", "*", "--server-side-encryption", "AES256",
                "--checksum-sha256", self.checksum, "--body", f"/proc/self/fd/{fd}",
            ])
            self.assertEqual(os.read(fd, len(self.body) + 1), self.body)
            for key in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_ENDPOINT_URL_S3"):
                self.assertNotIn(key, kwargs["env"])
            for key in ("AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE", "BOTO_CONFIG"):
                self.assertEqual(kwargs["env"][key], "/dev/null")
            self.assertEqual(kwargs["env"]["AWS_MAX_ATTEMPTS"], "1")
            self.assertEqual(kwargs["stderr"], subprocess.DEVNULL)
            self.assertEqual(kwargs["stdout"], subprocess.PIPE)
            return subprocess.CompletedProcess(command, 0, json.dumps({
                "ChecksumSHA256": self.checksum, "ServerSideEncryption": "AES256",
            }))

        self.aws.side_effect = put
        with patch.dict(os.environ, {
            "AWS_ACCESS_KEY_ID": "r2-id", "AWS_SECRET_ACCESS_KEY": "r2-secret",
            "AWS_SESSION_TOKEN": "r2-token", "AWS_ENDPOINT_URL_S3": "https://example.invalid",
        }):
            upload.retain(*self.args)
        self.aws.assert_called_once()

    def test_collision_or_unconfirmed_response_does_not_retry(self):
        self.aws.side_effect = subprocess.CalledProcessError(254, "aws", stderr=b"PreconditionFailed")
        with self.assertRaises(subprocess.CalledProcessError):
            upload.retain(*self.args)
        self.aws.assert_called_once()
        self.aws.reset_mock(side_effect=True)
        self.aws.return_value.stdout = b'{"ChecksumSHA256":"wrong","ServerSideEncryption":"AES256"}'
        with self.assertRaises(ValueError):
            upload.retain(*self.args)
        self.aws.assert_called_once()

    def test_wrong_boot_or_digest_and_symlink_are_rejected_before_upload(self):
        with self.assertRaises(ValueError):
            upload.retain("other-boot", *self.args[1:])
        with self.assertRaises(ValueError):
            upload.retain(*self.args[:-1], "0" * 64)
        self.attempts.unlink()
        self.attempts.symlink_to(upload.BOOT_ID)
        with self.assertRaises(OSError):
            upload.retain(*self.args)
        self.aws.assert_not_called()

    def test_oversized_file_is_rejected_before_content_read_or_upload(self):
        with self.attempts.open("r+b") as source:
            source.truncate(upload.MAX_ATTEMPTS_BYTES + 1)
        fdopen = os.fdopen
        read = Mock(side_effect=AssertionError("oversized receipt content was read"))

        def watch_read(*args):
            source = fdopen(*args)
            source.read = read
            return source

        with patch.object(upload.os, "fdopen", side_effect=watch_read):
            with self.assertRaisesRegex(ValueError, "size is outside the export limit"):
                upload.retain(*self.args)
        read.assert_not_called()
        self.aws.assert_not_called()
