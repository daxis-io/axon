"""Offline checks for the approval gate and exact image identity."""
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

import publish


def encode(data):
    return json.dumps(data).encode()


def registry_error(status, code):
    return HTTPError("https://ghcr.io", status, "stub", {}, io.BytesIO(encode({"errors": [{"code": code}]})))


class PublishChecks(unittest.TestCase):
    def setUp(self):
        self.config = encode({"architecture": "amd64", "os": "linux"})
        self.config_digest = publish.digest(self.config)
        self.manifest = {
            "schemaVersion": 2, "mediaType": publish.MANIFEST_TYPES[0],
            "config": {"digest": self.config_digest, "size": len(self.config)},
            "layers": [{"digest": "sha256:" + "a" * 64}],
        }
        self.env = {
            "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": "daxis-io/axon",
            "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": "a" * 40,
            "REVIEWED_SHA": "a" * 40, "EXPECTED_CONFIG": self.config_digest,
            "CONFIRMATION": "PUBLISH AXON BALLISTA PUBLICLY", "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1",
        }

    def test_dispatch_inputs_and_ref(self):
        self.assertEqual(publish.gate(self.env), "a" * 40 + "-run-123")
        for key, invalid in (
            ("GITHUB_EVENT_NAME", "pull_request"), ("GITHUB_REPOSITORY", "fork/axon"),
            ("GITHUB_REF", "refs/heads/topic"), ("REVIEWED_SHA", "b" * 40),
            ("REVIEWED_SHA", "abc123"), ("REVIEWED_SHA", "A" * 40),
            ("EXPECTED_CONFIG", "sha256:abc123"), ("EXPECTED_CONFIG", "${x}"),
            ("CONFIRMATION", "PUBLISH AXON BALLISTA"), ("GITHUB_RUN_ID", "123/../latest"),
        ):
            with self.subTest(key=key, invalid=invalid), self.assertRaises(ValueError):
                publish.gate({**self.env, key: invalid})
        for key in ("REVIEWED_SHA", "EXPECTED_CONFIG", "CONFIRMATION"):
            with self.subTest(missing=key), self.assertRaises(ValueError):
                publish.gate({k: v for k, v in self.env.items() if k != key})

    def test_match_and_readback_refusals(self):
        raw = encode(self.manifest)
        identity = publish.digest(raw)
        self.assertEqual(publish.verify(raw, self.config, self.config_digest, identity), identity)
        for manifest, config, expected, manifest_digest in (
            (raw, self.config, "sha256:" + "b" * 64, identity),
            (raw, self.config + b" ", self.config_digest, identity),
            (raw + b" ", self.config, self.config_digest, identity),
            (encode({**self.manifest, "config": {"digest": self.config_digest, "size": 1}}),
             self.config, self.config_digest, None),
            (encode({"mediaType": "application/vnd.oci.image.index.v1+json", "schemaVersion": 2}),
             self.config, self.config_digest, None),
        ):
            with self.assertRaises(ValueError):
                publish.verify(manifest, config, expected, manifest_digest)

    def test_wrong_platform_even_when_hash_matches(self):
        for os_, arch in (("linux", "arm64"), ("windows", "amd64")):
            with self.subTest(os=os_, arch=arch), self.assertRaisesRegex(ValueError, "linux/amd64"):
                config = encode({"os": os_, "architecture": arch})
                config_digest = publish.digest(config)
                manifest = {**self.manifest, "config": {"digest": config_digest, "size": len(config)}}
                publish.verify(encode(manifest), config, config_digest)

    def test_tampered_transfer_refused_before_registry(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(publish, "require_absent") as probe:
            path = Path(directory)
            (path / "manifest.json").write_bytes(encode(self.manifest))
            (path / self.config_digest[7:]).write_bytes(self.config + b" ")
            env = {**self.env, "QUALIFIED_MANIFEST": publish.digest(encode(self.manifest))}
            with self.assertRaisesRegex(ValueError, "Config digest"):
                publish.publish(path, path / "receipt", env)
            probe.assert_not_called()

    def test_tag_presence_and_registry_errors_fail_closed(self):
        cases = ((200, None, False), (404, "MANIFEST_UNKNOWN", True),
                 (404, "NAME_UNKNOWN", True), (404, "DENIED", False),
                 (401, "UNAUTHORIZED", False), (503, "UNKNOWN", False))
        for status, code, allowed in cases:
            with self.subTest(status=status, code=code):
                response = io.BytesIO(b"") if status == 200 else registry_error(status, code)
                opener = Mock(side_effect=[io.BytesIO(b'{"token":"offline-fixture"}'), response])
                if allowed:
                    publish.require_absent("example", "offline", opener)
                else:
                    with self.assertRaises(ValueError):
                        publish.require_absent("example", "offline", opener)
                self.assertEqual(opener.call_count, 2)

    def stub_publication(self):
        self.path = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.manifest_bytes = encode(self.manifest)
        self.manifest_digest = publish.digest(self.manifest_bytes)
        self.image = self.path / "image"
        self.image.mkdir()
        (self.image / "manifest.json").write_bytes(self.manifest_bytes)
        (self.image / self.config_digest[7:]).write_bytes(self.config)
        self.receipt = self.path / "receipt.json"
        self.summary = self.path / "summary"
        self.env.update(GITHUB_ACTOR="fixture-owner", GHCR_TOKEN="offline-fixture",
                        QUALIFIED_MANIFEST=self.manifest_digest, GITHUB_STEP_SUMMARY=str(self.summary))
        self.tag = "a" * 40 + "-run-123"
        self.ref = f"{publish.IMAGE}:{self.tag}"
        self.calls = Mock()
        self.enterContext(patch.object(publish, "build_opener", return_value=self.calls.registry))
        self.enterContext(patch.object(publish.subprocess, "run", self.calls.push))
        self.enterContext(patch.object(publish.subprocess, "check_output", self.calls.inspect))

    def allow_tag(self):
        self.calls.registry.open.side_effect = [io.BytesIO(b'{"token":"offline-fixture"}'),
                                                registry_error(404, "MANIFEST_UNKNOWN")]

    def assert_no_receipt(self):
        self.assertFalse(self.receipt.exists())
        self.assertFalse(self.summary.exists())

    def test_publish_after_absent_tag_and_verified_readback(self):
        self.stub_publication()
        self.allow_tag()
        self.calls.inspect.side_effect = [self.manifest_bytes, self.config]
        publish.publish(self.image, self.receipt, self.env)
        self.assertEqual([call[0] for call in self.calls.mock_calls],
                         ["registry.open", "registry.open", "push", "inspect", "inspect"])
        request = self.calls.registry.open.call_args.args[0]
        self.assertEqual(request.full_url, f"https://ghcr.io/v2/{publish.PACKAGE}/manifests/{self.tag}")
        command = self.calls.push.call_args.args[0]
        self.assertEqual(command[:4], ["skopeo", "copy", "--preserve-digests", "--dest-authfile"])
        self.assertEqual(command[5:], [f"dir:{self.image}", f"docker://{self.ref}"])
        manifest_call, config_call = self.calls.inspect.call_args_list
        self.assertEqual(manifest_call.args[0][-1], f"docker://{self.ref}")
        self.assertEqual(config_call.args[0][-2:], ["--config", f"docker://{publish.IMAGE}@{self.manifest_digest}"])
        result = json.loads(self.receipt.read_text())
        self.assertEqual(result, {"image": publish.IMAGE, "tag": self.tag, "manifest_digest": self.manifest_digest,
                                  "config_digest": self.config_digest, "platform": "linux/amd64",
                                  "commit": self.env["REVIEWED_SHA"], "run_id": "123"})
        for value in (self.ref, self.manifest_digest, self.config_digest):
            self.assertIn(value, self.summary.read_text())

    def test_failed_readback_reports_tag_and_digest_without_receipt(self):
        self.stub_publication()
        for readback in ([self.manifest_bytes + b" ", self.config], [self.manifest_bytes, self.config + b" "],
                         [subprocess.TimeoutExpired("skopeo inspect", 30)]):
            with self.subTest(readback=readback):
                self.calls.reset_mock()
                self.allow_tag()
                self.calls.inspect.side_effect = readback
                with self.assertRaisesRegex(ValueError, "Readback failed") as refusal:
                    publish.publish(self.image, self.receipt, self.env)
                self.assertIn(self.ref, str(refusal.exception))
                self.assertIn(self.manifest_digest, str(refusal.exception))
                self.calls.push.assert_called_once()
                self.assert_no_receipt()

    def test_network_and_token_failures_never_push(self):
        self.stub_publication()
        for replies, error in (
            ([URLError("offline")], URLError),
            ([registry_error(401, "UNAUTHORIZED")], ValueError),
            ([registry_error(403, "DENIED")], ValueError),
            ([io.BytesIO(b"{}")], KeyError),
            ([io.BytesIO(b'{"token":"offline-fixture"}'), URLError("offline")], URLError),
        ):
            with self.subTest(error=error):
                self.calls.reset_mock()
                self.calls.registry.open.side_effect = replies
                with self.assertRaises(error):
                    publish.publish(self.image, self.receipt, self.env)
                self.assertEqual(self.calls.registry.open.call_count, len(replies))
                self.calls.push.assert_not_called()
                self.calls.inspect.assert_not_called()
                self.assert_no_receipt()

    def test_rerun_never_reaches_registry(self):
        self.stub_publication()
        for attempt in ("2", "01", ""):
            with self.subTest(attempt=attempt), self.assertRaisesRegex(ValueError, "fresh dispatch"):
                publish.publish(self.image, self.receipt, {**self.env, "GITHUB_RUN_ATTEMPT": attempt})
        self.assertEqual(self.calls.mock_calls, [])
        self.assert_no_receipt()


if __name__ == "__main__":
    unittest.main()
