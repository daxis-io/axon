#!/usr/bin/env python3
"""Installs one exact browser-qualification-wasm artifact: python3 -I fetch_wasm.py <new-directory>

The request is the `inputs` object of the JSON file at GITHUB_EVENT_PATH:
  wasm_artifact_url  https://github.com/daxis-io/axon/actions/runs/RUN/artifacts/ARTIFACT
  archive_sha256     digest of the whole artifact ZIP
  wasm_sha256        digest of axon_web_wasm_bg.wasm

The loader in the archive runs too, so nothing is unpacked until the whole archive matches. There is no
default and no fallback to another build. Messages are fixed: they never repeat an input, a path, an
archive entry or a reply from GitHub.
"""

import hashlib
import io
import json
import os
import re
import stat
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

REPOSITORY = "daxis-io/axon"
ARTIFACT_NAME = "browser-qualification-wasm"
URL = re.compile(rf"https://github\.com/{REPOSITORY}/actions/runs/([0-9]{{1,20}})/artifacts/([0-9]{{1,20}})")
SHA256 = re.compile(r"[0-9a-f]{64}")
WASM = "axon_web_wasm_bg.wasm"
INSTALLED = (WASM, f"{WASM}.d.ts", "axon_web_wasm.js", "axon_web_wasm.d.ts")
ENTRIES = sorted((*INSTALLED, "SHA256SUMS"))
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
MAX_UNPACKED_BYTES = 128 * 1024 * 1024


class Rejected(Exception):
    """Carries a fixed message."""


def require(condition, message):
    if not condition:
        raise Rejected(message)


def read_request():
    try:
        inputs = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_bytes())["inputs"]
        url, archive, wasm = (
            str(inputs.get(name)) for name in ("wasm_artifact_url", "archive_sha256", "wasm_sha256")
        )
    except (KeyError, OSError, ValueError, TypeError, AttributeError):
        raise Rejected("The dispatch event could not be read.") from None
    match = URL.fullmatch(url)
    require(match, f"The artifact URL is not a {REPOSITORY} run artifact URL.")
    require(SHA256.fullmatch(archive), "The archive digest is not a lowercase SHA-256.")
    require(SHA256.fullmatch(wasm), "The WASM digest is not a lowercase SHA-256.")
    return int(match[1]), int(match[2]), archive, wasm


def api(path):
    return subprocess.run(
        ["gh", "api", f"repos/{REPOSITORY}/actions/artifacts/{path}"], capture_output=True, timeout=300
    )


def download(run, artifact):
    lookup = api(artifact)
    require(
        lookup.returncode == 0 or b"HTTP 404" not in lookup.stderr,
        "The artifact does not exist. It was deleted, or it expired and was removed.",
    )
    try:
        require(lookup.returncode == 0, "The artifact could not be looked up.")
        found = json.loads(lookup.stdout)
        name, expired, size = found["name"], found["expired"], int(found["size_in_bytes"])
        actual_run = found["workflow_run"]["id"]
    except (KeyError, ValueError, TypeError):
        raise Rejected("The artifact could not be looked up.") from None
    require(actual_run == run, "The artifact belongs to another run.")
    require(name == ARTIFACT_NAME, f"The artifact is not {ARTIFACT_NAME}.")
    require(expired is False, "The artifact has expired. Choose a retained build and its digests.")
    require(size <= MAX_ARCHIVE_BYTES, "The archive is larger than expected.")
    archive = api(f"{artifact}/zip")
    require(archive.returncode == 0, "The artifact could not be downloaded.")
    return archive.stdout


def is_plain_file(entry):
    kind = stat.S_IFMT(entry.external_attr >> 16)
    return kind in (0, stat.S_IFREG) and not entry.is_dir()


def unpack(archive):
    try:
        with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
            entries = bundle.infolist()
            # orig_filename is the name before zipfile cuts it at a null byte.
            require(
                sorted(entry.orig_filename for entry in entries) == ENTRIES
                and all(is_plain_file(entry) for entry in entries)
                and sum(entry.file_size for entry in entries) <= MAX_UNPACKED_BYTES,
                "The archive does not have the expected layout.",
            )
            return {name: bundle.read(name) for name in INSTALLED}
    except Rejected:
        raise
    except Exception:  # zipfile raises many types for a damaged archive.
        raise Rejected("The archive could not be unpacked.") from None


def install(files, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as staging:
        bundle = Path(staging) / "bundle"
        bundle.mkdir()
        for name, body in files.items():
            (bundle / name).write_bytes(body)
        bundle.rename(target)


def main(target):
    run, artifact, archive_digest, wasm_digest = read_request()
    require(not os.path.lexists(target), "The target directory already exists.")
    archive = download(run, artifact)
    require(
        hashlib.sha256(archive).hexdigest() == archive_digest,
        "The archive does not have the expected digest.",
    )
    files = unpack(archive)
    require(
        hashlib.sha256(files[WASM]).hexdigest() == wasm_digest,
        "The WASM does not have the expected digest.",
    )
    install(files, target)


if __name__ == "__main__":
    try:
        require(len(sys.argv) == 2, "Expected one argument, the new directory.")
        main(Path(sys.argv[1]))
    except Exception as error:
        message = str(error) if isinstance(error, Rejected) else "The artifact could not be installed."
        print(f"::error title=WASM artifact not usable::{message}")
        sys.exit(1)
    print("Installed the verified WASM bundle.")
