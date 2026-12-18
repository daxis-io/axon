"""Offline protocol tests. All provider requests are mocked."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import stat
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import r2_provision_guest as guest

spec = importlib.util.spec_from_file_location(
    "operator", Path(__file__).with_name("r2-provision.py")
)
assert spec is not None and spec.loader is not None
operator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(operator)

INSTANCE = "i-0123456789abcdef0"
BOOT = "a" * 8 + "-aaaa-aaaa-aaaa-" + "a" * 12
COMMAND = BOOT.replace("a", "b")
ENV = {
    "AWS_ACCESS_KEY_ID": "offline-id",
    "AWS_SECRET_ACCESS_KEY": "offline-value",
    "AWS_ENDPOINT_URL_S3": "https://" + "c" * 32 + ".r2.cloudflarestorage.com",
}


def binding():
    return {
        "aws_account": "012345678901",
        "bucket": "approved-private-inputs",
        "prefix": "inputs/approved/",
        "boot_id": BOOT,
        "instance_id": INSTANCE,
        "nonce": "d" * 32,
        "transfer": "e" * 32,
        "endpoint": ENV["AWS_ENDPOINT_URL_S3"],
        "expires_unix": int(time.time()) + 240,
    }


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.binding = binding()
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.state = self.directory / "provision"
        self.loader = self.directory / "loader"
        self.loader.mkdir()
        self.arm_cleanup = False
        self.ciphertext = b""
        self.real_run = guest.guest_run

    def guest_command(self, ctx, *args, body=None):
        if args[0] == "systemd-run":
            self.assertFalse((self.state / "key.pem").exists())
            self.assertEqual(args[-1], str(self.state))
            self.arm_cleanup = True
            return b""
        if args[0] == "aws":
            self.assertEqual(list(args[7:13]), guest.object_args(ctx))
            Path(args[-1]).write_bytes(self.ciphertext)
            return b""
        self.assertTrue(self.arm_cleanup)
        return self.real_run(ctx, *args, body=body)

    def transport(self, change=None):
        with (
            patch.dict(guest.GUEST_ENV, {"PATH": os.environ["PATH"]}),
            patch.object(guest, "guest_run", side_effect=self.guest_command),
            patch.object(guest, "private_directory", return_value=True),
            patch.object(guest, "loader_path", return_value=self.loader),
            patch.object(guest.os, "fchown"),
        ):
            reply = guest.prepare(self.binding, self.state)
            self.ciphertext = operator.encrypt(self.binding, ENV, reply, self.directory)
            digest = hashlib.sha256(self.ciphertext).hexdigest()
            if change == "ciphertext":
                self.ciphertext = self.ciphertext[:-1] + bytes(
                    [self.ciphertext[-1] ^ 1]
                )
            if change == "tag":
                self.ciphertext = self.ciphertext[:-1] + bytes(
                    [self.ciphertext[-1] ^ 1]
                )
                digest = hashlib.sha256(self.ciphertext).hexdigest()
            if change == "binding":
                wrong = self.binding | {"boot_id": COMMAND}
                self.ciphertext = operator.encrypt(
                    wrong, ENV, reply | {"binding": wrong}, self.directory
                )
                digest = hashlib.sha256(self.ciphertext).hexdigest()
            guest.publish(self.binding, self.state, self.loader, digest)

    def test_cms_round_trip_and_atomic_loader_file(self):
        self.transport()
        path = self.loader / "credentials.json"
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        self.assertEqual(path.stat().st_nlink, 1)
        envelope = json.loads(path.read_bytes())
        self.assertTrue(envelope.pop("env") == ENV)
        self.assertEqual(
            envelope,
            {
                name: self.binding[name]
                for name in ("instance_id", "boot_id", "nonce", "expires_unix")
            },
        )
        self.assertEqual([path.name for path in self.state.iterdir()], ["binding.json"])
        structure = subprocess.run(
            ["openssl", "cms", "-cmsout", "-print", "-inform", "DER"],
            input=self.ciphertext,
            capture_output=True,
            check=True,
        ).stdout
        for oid in (
            b"id-smime-ct-authEnvelopedData",
            b"rsaesOaep",
            b"aes-256-gcm",
            b"sha256",
        ):
            self.assertIn(oid, structure)

    def test_replaced_ciphertext_rejected(self):
        with self.assertRaises(ValueError):
            self.transport("ciphertext")
        self.assertEqual(list(self.loader.iterdir()), [])
        self.assertFalse((self.state / "key.pem").exists())

    def test_invalid_gcm_tag_rejected_even_with_matching_digest(self):
        with self.assertRaises(subprocess.CalledProcessError):
            self.transport("tag")
        self.assertEqual(list(self.loader.iterdir()), [])
        self.assertFalse((self.state / "key.pem").exists())

    def test_authenticated_wrong_boot_rejected(self):
        with self.assertRaises(ValueError):
            self.transport("binding")
        self.assertEqual(list(self.loader.iterdir()), [])
        self.assertFalse((self.state / "key.pem").exists())

    def test_guest_guard_requires_root_tmpfs_same_boot_and_loader(self):
        ctx = self.binding
        boot = self.directory / "boot_id"
        boot.write_text(BOOT)
        mounts = self.directory / "mountinfo"
        mounts.write_text(f"55 1 0:38 / {self.directory} rw - tmpfs tmpfs rw\n")
        with (
            patch.object(guest, "RUN", self.directory),
            patch.object(guest, "BOOT", boot),
            patch.object(guest, "MOUNTS", mounts),
            patch.object(guest.os, "geteuid", return_value=0),
            patch.object(guest, "private_directory", return_value=True),
        ):
            with self.assertRaises(FileNotFoundError):
                guest.loader_path(ctx)
            path = self.directory / f"axon-r2-{ctx['nonce']}"
            path.mkdir()
            self.assertEqual(guest.loader_path(ctx), path)
            for wrong in (
                {"boot_id": COMMAND},
                {"expires_unix": 1},
                {"nonce": "f" * 32},
            ):
                with (
                    self.subTest(wrong=wrong),
                    self.assertRaises((ValueError, FileNotFoundError)),
                ):
                    guest.loader_path(ctx | wrong)
            mounts.write_text(mounts.read_text().replace("tmpfs", "ext4"))
            with self.assertRaises(ValueError):
                guest.loader_path(ctx)


class OperatorTests(unittest.TestCase):
    def test_ssm_matches_exact_invocation_before_accepting_output(self):
        invocation = {
            "CommandId": COMMAND,
            "InstanceId": INSTANCE,
            "DocumentName": operator.DOCUMENT,
            "PluginName": "aws:runShellScript",
            "ResponseCode": 0,
            "Status": "Success",
            "StandardOutputContent": '{"binding":{}}',
        }
        for wrong in (
            {"CommandId": BOOT},
            {"InstanceId": "i-ffffffff"},
            {"DocumentName": "another"},
            {"PluginName": "another"},
            {"ResponseCode": 1},
            {"Status": "Failed"},
        ):
            with (
                self.subTest(wrong=wrong),
                contextlib.redirect_stderr(io.StringIO()),
                patch.object(
                    operator,
                    "aws",
                    side_effect=[
                        {"Command": {"CommandId": COMMAND}},
                        invocation | wrong,
                    ],
                ),
                self.assertRaises(ValueError),
            ):
                operator.invoke("prepare", binding())
        with (
            contextlib.redirect_stderr(io.StringIO()),
            patch.object(
                operator,
                "aws",
                side_effect=[{"Command": {"CommandId": COMMAND}}, invocation],
            ) as aws,
        ):
            self.assertEqual(operator.invoke("prepare", binding()), {"binding": {}})
        sent, read = [call.args for call in aws.call_args_list]
        self.assertEqual(
            sent[:6],
            (
                "ssm",
                "send-command",
                "--document-name",
                operator.DOCUMENT,
                "--instance-ids",
                INSTANCE,
            ),
        )
        self.assertEqual(
            read,
            (
                "ssm",
                "get-command-invocation",
                "--command-id",
                COMMAND,
                "--instance-id",
                INSTANCE,
            ),
        )

    def test_expiry_and_r2_endpoint_binding(self):
        with self.assertRaises(ValueError):
            guest.validate_binding(binding() | {"expires_unix": int(time.time()) - 1})
        with self.assertRaises(ValueError):
            guest.validate_env(ENV, "https://" + "f" * 32 + ".r2.cloudflarestorage.com")

    def test_cleanup_only_after_acknowledged_put_and_reports_unknown(self):
        for problem in (
            "none",
            "wrong-account",
            "put",
            "publish",
            "delete",
            "versioned",
        ):
            with self.subTest(problem=problem):
                self.check_cleanup(problem)

    def check_cleanup(self, problem):
        ctx = binding()
        etag = '"' + "f" * 32 + '"'
        requests = []
        objects = {}

        def aws(*args, **kwargs):
            requests.append(args[:2])
            if args[0] == "sts":
                return {
                    "Account": "9" * 12
                    if problem == "wrong-account"
                    else ctx["aws_account"]
                }
            if args[1] == "put-object":
                self.assertEqual(list(args[2:8]), guest.object_args(ctx))
                self.assertEqual(args[8:11], ("--if-none-match", "*", "--body"))
                objects[args[5]] = Path(args[-1]).read_bytes()
                if problem == "put":
                    raise TimeoutError
                return {"ETag": etag} | (
                    {"VersionId": "opaque-version"} if problem == "versioned" else {}
                )
            self.assertEqual(list(args[2:8]), guest.object_args(ctx))
            expected = (
                ("--version-id=opaque-version",)
                if problem == "versioned"
                else ("--if-match", etag)
            )
            self.assertEqual(args[8:], expected)
            if problem == "delete":
                raise TimeoutError
            del objects[args[5]]
            return {}

        def invoke(operation, public_binding, digest=None):
            self.assertEqual(public_binding, ctx)
            if operation == "prepare":
                return {}
            self.assertEqual(
                digest, hashlib.sha256(next(iter(objects.values()))).hexdigest()
            )
            if problem == "publish":
                raise TimeoutError
            return {"published": ctx["transfer"], "sha256": digest}

        output = io.StringIO()
        with (
            contextlib.redirect_stderr(output),
            contextlib.redirect_stdout(output),
            patch.object(operator, "aws", side_effect=aws),
            patch.object(operator, "invoke", side_effect=invoke),
            patch.object(operator, "encrypt", return_value=b"mock ciphertext"),
        ):
            self.assertEqual(
                operator.provision(ctx, ENV), int(problem not in ("none", "versioned"))
            )
            self.assertEqual(bool(objects), problem in ("put", "delete"))
            self.assertEqual(
                ("s3api", "delete-object") in requests,
                problem not in ("put", "wrong-account"),
            )
            if problem == "wrong-account":
                self.assertEqual(requests, [("sts", "get-caller-identity")])
            if problem == "put":
                self.assertIn("S3: unknown", output.getvalue())
            if problem == "publish":
                self.assertIn(
                    "Publication: unknown. S3: cleanup confirmed", output.getvalue()
                )
            if problem == "delete":
                self.assertIn(
                    "Publication: confirmed. S3: cleanup unconfirmed", output.getvalue()
                )
            self.assertFalse(
                any(secret in output.getvalue() for secret in ENV.values())
            )


if __name__ == "__main__":
    unittest.main()
