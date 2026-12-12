"""Create the minimal #148 snapshot or stage it for the two pinned browser harnesses."""

import argparse
import gzip
import hashlib
import io
import json
import subprocess
import tarfile
from pathlib import Path

ORIGINAL = "8d52f15dfd303e1dec500afc5fd4d3cc29d414e2"
ROOT = "apps/axon-web/tests/fixtures"
HERE = Path(__file__).resolve().parent
ARCHIVE = HERE / "fixtures.tar.gz"

GIT_MANIFEST = """        manifest = json.loads(
            subprocess.check_output(
                ["git", "show", f"{FIXTURE_REV}:{manifest_path.relative_to(PROOF)}"],
                cwd=HERE,
            )
        )"""
SNAPSHOT_MANIFEST = "        manifest = json.loads(manifest_path.read_bytes())"


def git(*args):
    return subprocess.check_output(["git", *args])


def create(output):
    paths = set()
    for entry in git("ls-tree", "-rz", "--name-only", ORIGINAL, ROOT).split(b"\0"):
        oracle = entry.decode()
        if not (oracle.startswith(f"{ROOT}/canonical-checkpoint-") and
                oracle.endswith("/independent-oracle.json")):
            continue
        root = oracle.rsplit("/", 1)[0]
        manifest = f"{root}/fixture-manifest.json"
        paths.update((oracle, manifest))
        objects = json.loads(git("show", f"{ORIGINAL}:{manifest}"))["objects"]
        paths.update(f"{root}/table/{obj['relative_path']}" for obj in objects)
    if len(paths) != 115:
        raise ValueError(f"unexpected fixture inventory: {len(paths)}")
    data = git("archive", "--format=tar", ORIGINAL, "--", *sorted(paths))
    with output.open("xb") as dest, gzip.GzipFile(filename="", fileobj=dest, mode="wb", mtime=0) as stream:
        stream.write(data)


def stage(worker):
    snapshot = ARCHIVE.read_bytes()
    expected = (HERE / "fixtures.sha256").read_text().split()[0]
    if hashlib.sha256(snapshot).hexdigest() != expected:
        raise ValueError("fixture snapshot SHA-256 mismatch")
    # Parse the same bytes that were checked. The data filter excludes unsafe types and paths.
    with tarfile.open(fileobj=io.BytesIO(snapshot)) as archive:
        archive.extractall(worker / ".proof", filter="data")
    for filename in ("qualify.py", "wire.py"):
        path = worker / "poc/roeap-browser" / filename
        source = path.read_text()
        if source.count(GIT_MANIFEST) != 1:
            raise ValueError(f"unexpected fixture reader in {path}")
        path.write_text(source.replace(GIT_MANIFEST, SNAPSHOT_MANIFEST))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("create", "stage"))
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    {"create": create, "stage": stage}[args.mode](args.path)
