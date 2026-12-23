"""Controls for fetch_wasm.py on small harmless archives and a stubbed `gh`. No network, no real WASM."""

import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
import warnings
import zipfile
from pathlib import Path

SCRIPT = Path(__file__).with_name("fetch_wasm.py")
SECRET = "SENTINEL_SECRET"
WASM_NAME = "axon_web_wasm_bg.wasm"
WASM = b"\0asm harmless fixture"
FILES = {
    "SHA256SUMS": b"fixture\n",
    "axon_web_wasm.d.ts": b"export {};\n",
    "axon_web_wasm.js": b"export {};\n",
    WASM_NAME: WASM,
    f"{WASM_NAME}.d.ts": b"export {};\n",
}
INSTALLED = {name: body for name, body in FILES.items() if name != "SHA256SUMS"}
URL = "https://github.com/daxis-io/axon/actions/runs/12/artifacts/34"
ARTIFACT = {
    "name": "browser-qualification-wasm",
    "expired": False,
    "size_in_bytes": 1000,
    "workflow_run": {"id": 12},
}
GH = f"""#!{sys.executable} -I
import os, pathlib, sys
here = pathlib.Path(sys.argv[0]).parent
kind = "zip" if sys.argv[-1].endswith("/zip") else "json"
failure = here / (kind + ".error")
if failure.exists():
    sys.exit(failure.read_text())
sys.stdout.buffer.write((here / kind).read_bytes())
"""


def sha256(body):
    return hashlib.sha256(body).hexdigest()


def archive(files=FILES, extra=()):
    """`extra` holds (ZipInfo or name, body) pairs, written after the ordinary files."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as bundle, warnings.catch_warnings():
        warnings.simplefilter("ignore")  # Duplicate names are deliberate.
        for name, body in [*files.items(), *extra]:
            bundle.writestr(name, body)
    return buffer.getvalue()


def with_mode(name, mode):
    info = zipfile.ZipInfo(name)
    info.create_system = 3
    info.external_attr = mode << 16
    return info


def without(name):
    return {key: body for key, body in FILES.items() if key != name}


class FetchWasm(unittest.TestCase):
    def fetch(self, body=None, artifact=ARTIFACT, errors=(), event=None, exists=False, **inputs):
        body = archive() if body is None else body
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            (root / "gh").write_text(GH)
            (root / "gh").chmod(0o755)
            (root / "json").write_text(artifact if isinstance(artifact, str) else json.dumps(artifact))
            (root / "zip").write_bytes(body)
            for kind, text in dict(errors).items():
                (root / f"{kind}.error").write_text(text)
            values = {
                "wasm_artifact_url": URL,
                "archive_sha256": sha256(body),
                "wasm_sha256": sha256(WASM),
                **inputs,
            }
            (root / "event").write_text(json.dumps({"inputs": values}) if event is None else event)
            target = root / "app" / "wasm"
            if exists:
                target.mkdir(parents=True)
            result = subprocess.run(
                [sys.executable, "-I", SCRIPT, target],
                env={
                    **os.environ,
                    "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                    "GITHUB_EVENT_PATH": str(root / "event"),
                },
                capture_output=True,
                text=True,
                timeout=30,
            )
            output = result.stdout + result.stderr
            for raw in (SECRET, str(root), URL, *(v for v in values.values() if isinstance(v, str) and v)):
                self.assertNotIn(raw, output)
            self.assertNotIn("Traceback", output)
            parent = target.parent
            left = sorted(path.name for path in parent.iterdir()) if parent.exists() else []
            installed = {path.name: path.read_bytes() for path in target.iterdir()} if target.exists() else None
            return result.returncode, output, installed, left

    def rejects(self, message, **options):
        code, output, installed, left = self.fetch(**options)
        self.assertEqual(code, 1, output)
        self.assertEqual(output, f"::error title=WASM artifact not usable::{message}\n")
        self.assertEqual(installed, {} if options.get("exists") else None)
        self.assertEqual(left, ["wasm"] if options.get("exists") else [])

    def test_installs_only_the_build_files_of_the_verified_archive(self):
        code, output, installed, left = self.fetch()
        self.assertEqual((code, output), (0, "Installed the verified WASM bundle.\n"))
        self.assertEqual(installed, INSTALLED)
        self.assertEqual(left, ["wasm"])

    def test_rejects_bad_requests_without_echoing_them(self):
        url = "The artifact URL is not a daxis-io/axon run artifact URL."
        for value in (
            SECRET,
            f"{URL}\n",
            f"{URL}\n::set-output name=x::{SECRET}",
            URL.replace("daxis-io/axon", f"{SECRET}/axon"),
            URL.replace("34", "٣٤"),
            None,
        ):
            with self.subTest(value=value):
                self.rejects(url, wasm_artifact_url=value)
        for name, message in (
            ("archive_sha256", "The archive digest is not a lowercase SHA-256."),
            ("wasm_sha256", "The WASM digest is not a lowercase SHA-256."),
        ):
            for value in (SECRET, "", "A" * 64, "a" * 64 + "\n", None):
                with self.subTest(name=name, value=value):
                    self.rejects(message, **{name: value})
        for event in (SECRET, "[]", '{"inputs": null}'):
            with self.subTest(event=event):
                self.rejects("The dispatch event could not be read.", event=event)

    def test_rejects_an_artifact_that_is_missing_expired_or_another_one(self):
        missing = "The artifact does not exist. It was deleted, or it expired and was removed."
        lookup = "The artifact could not be looked up."
        self.rejects(missing, errors={"json": f"gh: {SECRET} (HTTP 404)"})
        self.rejects(lookup, errors={"json": f"gh: {SECRET} (HTTP 401)"})
        self.rejects(lookup, artifact=SECRET)
        self.rejects(lookup, artifact={"name": SECRET})
        self.rejects(
            "The artifact belongs to another run.", artifact={**ARTIFACT, "workflow_run": {"id": 13}}
        )
        self.rejects(
            "The artifact is not browser-qualification-wasm.", artifact={**ARTIFACT, "name": SECRET}
        )
        self.rejects(
            "The artifact has expired. Choose a retained build and its digests.",
            artifact={**ARTIFACT, "expired": True},
        )
        self.rejects(
            "The archive is larger than expected.", artifact={**ARTIFACT, "size_in_bytes": 10**9}
        )
        self.rejects("The artifact could not be downloaded.", errors={"zip": SECRET})

    def test_rejects_an_archive_or_wasm_with_another_digest(self):
        self.rejects(
            "The archive does not have the expected digest.", archive_sha256=sha256(SECRET.encode())
        )
        # A changed loader next to the right WASM, which the WASM digest alone would accept.
        self.rejects(
            "The archive does not have the expected digest.",
            body=archive({**FILES, "axon_web_wasm.js": b"changed"}),
            archive_sha256=sha256(archive()),
        )
        self.rejects(
            "The WASM does not have the expected digest.", wasm_sha256=sha256(SECRET.encode())
        )

    def test_rejects_any_other_archive_layout(self):
        link = with_mode("axon_web_wasm.js", stat.S_IFLNK | 0o777)
        huge = b"\0" * (128 * 1024 * 1024 + 1)
        cases = {
            "missing entry": archive(without("axon_web_wasm.js")),
            "unexpected entry": archive(extra=[(SECRET, b"")]),
            "parent path": archive(extra=[(f"../{SECRET}", b"")]),
            "absolute path": archive(extra=[(f"/{SECRET}", b"")]),
            "folder": archive(extra=[("folder/", b"")]),
            "duplicate": archive(extra=[("axon_web_wasm.js", b"second")]),
            "name cut at a null byte": archive(
                without("axon_web_wasm.js"), [("axon_web_wasm.jsXhidden", b"")]
            ).replace(b"axon_web_wasm.jsX", b"axon_web_wasm.js\0"),
            "symbolic link": archive(without("axon_web_wasm.js"), [(link, b"/etc/hosts")]),
            "named pipe": archive(
                without("axon_web_wasm.js"),
                [(with_mode("axon_web_wasm.js", stat.S_IFIFO | 0o644), b"")],
            ),
            "too large when unpacked": archive({**FILES, "axon_web_wasm.js": huge}),
        }
        for name, body in cases.items():
            with self.subTest(name):
                self.rejects("The archive does not have the expected layout.", body=body)

    def test_rejects_an_archive_that_cannot_be_unpacked(self):
        stored = io.BytesIO()
        with zipfile.ZipFile(stored, "w") as bundle:
            for name, body in FILES.items():
                bundle.writestr(name, body)
        for name, body in {
            "not a ZIP": SECRET.encode(),
            "cut short": archive()[:-30],
            "bad checksum": stored.getvalue().replace(WASM, WASM[::-1]),
        }.items():
            with self.subTest(name):
                self.rejects("The archive could not be unpacked.", body=body)

    def test_never_replaces_an_existing_bundle(self):
        self.rejects("The target directory already exists.", exists=True)


if __name__ == "__main__":
    unittest.main()
