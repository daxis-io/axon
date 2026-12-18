"""Offline protocol tests. All provider requests are mocked."""

import contextlib
import ctypes
import hashlib
import importlib.util
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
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
        tmpfs = (
            "/dev/shm"
            if sys.platform == "linux" and Path("/dev/shm").is_dir()
            else None
        )
        temp = tempfile.TemporaryDirectory(dir=tmpfs)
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

    def native_rename(self):
        if sys.platform != "darwin":
            return contextlib.nullcontext()
        # Exercise the same atomic no-replace semantics locally on macOS.
        renameatx = ctypes.CDLL(None, use_errno=True).renameatx_np

        def renameat2(source, name, target, destination, flags):
            self.assertEqual(flags, 1)
            return renameatx(source, name, target, destination, 4)  # RENAME_EXCL

        return patch.object(
            guest.ctypes, "CDLL", return_value=SimpleNamespace(renameat2=renameat2)
        )

    def transport(self, change=None):
        with (
            patch.dict(guest.GUEST_ENV, {"PATH": os.environ["PATH"]}),
            patch.object(guest, "guest_run", side_effect=self.guest_command),
            patch.object(guest, "private_directory", return_value=True),
            patch.object(guest, "loader_path", return_value=self.loader),
            patch.object(guest.os, "fchown"),
            patch.object(
                guest.os,
                "link",
                side_effect=AssertionError("publication must stay one-link"),
            ),
            self.native_rename(),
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
            if change == "competing":
                rename = guest.rename_noreplace

                def compete(*args):
                    (self.loader / "credentials.json").write_bytes(
                        b"competing destination"
                    )
                    return rename(*args)

                with patch.object(guest, "rename_noreplace", side_effect=compete):
                    guest.publish(self.binding, self.state, self.loader, digest)
            elif change == "no-renameat2":
                with patch.object(guest.ctypes, "CDLL", return_value=object()):
                    guest.publish(self.binding, self.state, self.loader, digest)
            else:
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

    def test_competing_publication_stays_untouched(self):
        with self.assertRaises(FileExistsError):
            self.transport("competing")
        target = self.loader / "credentials.json"
        self.assertEqual(target.read_bytes(), b"competing destination")
        self.assertEqual(target.stat().st_nlink, 1)
        self.assertEqual([path.name for path in self.state.iterdir()], ["binding.json"])

    def test_unavailable_renameat2_fails_closed(self):
        with self.assertRaises(AttributeError):
            self.transport("no-renameat2")
        self.assertEqual(list(self.loader.iterdir()), [])
        self.assertEqual([path.name for path in self.state.iterdir()], ["binding.json"])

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

    def test_cleanup_uses_acknowledged_or_reconciled_ownership(self):
        for problem in (
            "none",
            "wrong-account",
            "publish",
            "delete",
            "versioned",
            "put-committed",
            "put-absent",
            "put-foreign",
            "put-wrong-digest",
            "put-delete",
            "put-malformed-response",
        ):
            with self.subTest(problem=problem):
                self.check_cleanup(problem)

    def check_cleanup(self, problem):
        ctx = binding()
        object_args = tuple(guest.object_args(ctx))
        etag = '"provider-generated-etag"'
        requests = []
        publishes = []
        object_body = None
        metadata = {}
        reads = 0
        ciphertext = b"mock ciphertext"

        def aws(*args, timeout=12):
            nonlocal object_body, metadata, reads
            requests.append(args[:2])
            if args[0] == "sts":
                return {
                    "Account": "9" * 12
                    if problem == "wrong-account"
                    else ctx["aws_account"]
                }
            self.assertEqual(args[2:8], object_args)
            if args[1] == "put-object":
                self.assertEqual(args[8:11], ("--if-none-match", "*", "--metadata"))
                metadata = json.loads(args[11])
                self.assertEqual(set(metadata), {"axon-r2-owner"})
                self.assertRegex(metadata["axon-r2-owner"], r"^[a-f0-9]{64}$")
                self.assertEqual(args[12], "--body")
                self.assertEqual(Path(args[13]).read_bytes(), ciphertext)
                if problem != "put-absent":
                    object_body = (
                        b"different ciphertext"
                        if problem == "put-wrong-digest"
                        else ciphertext
                    )
                if problem == "put-malformed-response":
                    return {}
                if problem.startswith("put-"):
                    raise TimeoutError
                return {"ETag": etag} | (
                    {"VersionId": "opaque-version"} if problem == "versioned" else {}
                )
            if args[1] == "get-object":
                self.assertEqual(timeout, 3)
                self.assertEqual(
                    args[8:10], ("--range", f"bytes=0-{guest.MAX_CIPHERTEXT}")
                )
                reads += 1
                if object_body is None or (problem == "put-committed" and reads == 1):
                    raise RuntimeError("NoSuchKey")
                Path(args[10]).write_bytes(object_body)
                return {
                    "ETag": etag,
                    "Metadata": {"axon-r2-owner": "0" * 64}
                    if problem == "put-foreign"
                    else metadata,
                }
            expected = (
                ("--version-id=opaque-version",)
                if problem == "versioned"
                else ("--if-match", etag)
            )
            self.assertEqual(args[8:], expected)
            if problem in ("delete", "put-delete"):
                raise RuntimeError("PreconditionFailed")
            object_body = None
            return {}

        def invoke(operation, public_binding, digest=None):
            self.assertEqual(public_binding, ctx)
            if operation == "prepare":
                return {}
            publishes.append(operation)
            self.assertEqual(digest, hashlib.sha256(ciphertext).hexdigest())
            if problem == "publish":
                raise TimeoutError
            return {"published": ctx["transfer"], "sha256": digest}

        output = io.StringIO()
        with (
            contextlib.redirect_stderr(output),
            contextlib.redirect_stdout(output),
            patch.object(operator, "aws", side_effect=aws),
            patch.object(operator, "invoke", side_effect=invoke),
            patch.object(operator, "encrypt", return_value=ciphertext),
            patch.object(operator.time, "sleep"),
        ):
            self.assertEqual(
                operator.provision(ctx, ENV), int(problem not in ("none", "versioned"))
            )
        unresolved = problem in ("put-absent", "put-foreign", "put-wrong-digest")
        self.assertEqual(
            ("s3api", "delete-object") in requests,
            not unresolved and problem != "wrong-account",
        )
        self.assertEqual(
            bool(publishes),
            not problem.startswith("put-") and problem != "wrong-account",
        )
        self.assertEqual(
            object_body is not None,
            problem in ("delete", "put-delete", "put-foreign", "put-wrong-digest"),
        )
        if problem == "wrong-account":
            self.assertEqual(requests, [("sts", "get-caller-identity")])
        if problem == "put-absent":
            self.assertEqual(reads, 3)
        if problem == "put-committed":
            self.assertEqual(reads, 2)
        if unresolved:
            self.assertIn("S3: upload unresolved", output.getvalue())
            self.assertIn(f"s3://{ctx['bucket']}/{object_args[3]}", output.getvalue())
        if problem in ("put-committed", "put-malformed-response"):
            self.assertIn(
                "Publication: not attempted. S3: cleanup confirmed", output.getvalue()
            )
        if problem == "publish":
            self.assertIn(
                "Publication: unknown. S3: cleanup confirmed", output.getvalue()
            )
        if problem in ("delete", "put-delete"):
            self.assertIn("S3: cleanup unconfirmed", output.getvalue())
        self.assertFalse(any(secret in output.getvalue() for secret in ENV.values()))


if __name__ == "__main__":
    unittest.main()
