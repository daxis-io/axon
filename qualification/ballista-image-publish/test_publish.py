"""Offline checks for the approval gate and exact image identity."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import publish


def encode(data):
    return json.dumps(data).encode()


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
            "CONFIRMATION": "PUBLISH AXON BALLISTA", "GITHUB_RUN_ID": "123",
        }

    def test_dispatch_inputs_and_ref(self):
        self.assertEqual(publish.gate(self.env), "a" * 40 + "-run-123")
        for key, invalid in (
            ("GITHUB_EVENT_NAME", "pull_request"), ("GITHUB_REPOSITORY", "fork/axon"),
            ("GITHUB_REF", "refs/heads/topic"), ("REVIEWED_SHA", "b" * 40),
            ("REVIEWED_SHA", "abc123"), ("REVIEWED_SHA", "A" * 40),
            ("EXPECTED_CONFIG", "sha256:abc123"), ("EXPECTED_CONFIG", "${x}"),
            ("CONFIRMATION", "publish"), ("GITHUB_RUN_ID", "123/../latest"),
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
                response = io.BytesIO(b"") if status == 200 else HTTPError(
                    "https://ghcr.io", status, "stub", {}, io.BytesIO(encode({"errors": [{"code": code}]})))
                opener = Mock(side_effect=[io.BytesIO(b'{"token":"offline-fixture"}'), response])
                if allowed:
                    publish.require_absent("example", "offline", opener)
                else:
                    with self.assertRaises(ValueError):
                        publish.require_absent("example", "offline", opener)
                self.assertEqual(opener.call_count, 2)


if __name__ == "__main__":
    unittest.main()
