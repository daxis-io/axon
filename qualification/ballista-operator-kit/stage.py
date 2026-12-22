"""Build no-network Worker bundles around the exact owner-supplied scan build."""

import argparse
from pathlib import Path
import shutil
import subprocess

from model import FIXTURE, HERE, LOCKDOWN_ENV, ROOT, SCAN, SETUP, WORKER_FILES, WORKERS, digest, require, write_private


def stage(scan, esbuild, out):
    for name, expected in SCAN.items():
        require(digest((scan / name).read_bytes()) == expected, f"scan digest mismatch: {name}")
    out.mkdir(mode=0o700)
    source = out / "build-src"
    for name in ("scan", "workers", "fixture"):
        (out / name).mkdir()
    for name in SCAN:
        shutil.copyfile(scan / name, out / "scan" / name)
    for name, row in FIXTURE.items():
        content = (SETUP / "fixture" / name).read_bytes()
        require(digest(content) == row["sha256"] and len(content) == row["size"], f"fixture mismatch: {name}")
        path = out / "fixture" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    inputs = [*WORKERS.glob("*.mjs"), SETUP / "Expected.json", SETUP / "bindings.json",
              HERE.parent / "offline-width-one-worker-bridge" / "wire.mjs"]
    inputs.extend(ROOT / "dist-exec" / "crates" / "front-door" / "worker" / "src" / name
                  for name in ("lib.js", "private-core.js"))
    for item in inputs:
        target = source / item.relative_to(ROOT)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(item, target)
    entry = source / WORKERS.relative_to(ROOT)
    (entry / "leaf-build").mkdir()
    for name in SCAN:
        shutil.copyfile(scan / name, entry / "leaf-build" / name)
    for name in sorted(WORKER_FILES):
        process = subprocess.run(
            [str(esbuild), str(entry / name.replace(".js", ".mjs")), "--bundle", "--format=esm",
             "--platform=browser", "--external:cloudflare:workers", "--external:*.wasm", "--log-level=error",
             "--outfile=" + str(out / "workers" / name)],
            env=LOCKDOWN_ENV, cwd=out, capture_output=True, timeout=30,
        )
        require(process.returncode == 0, f"offline bundle build failed: {name}")
    write_private(out / "pins.json", {
        "worker_sha256": {name: digest((out / "workers" / name).read_bytes()) for name in sorted(WORKER_FILES)},
        "scan_sha256": SCAN, "fixture_sha256": {k: v["sha256"] for k, v in FIXTURE.items()},
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scan-build", type=Path, required=True)
    parser.add_argument("--esbuild", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    stage(args.scan_build.resolve(), args.esbuild.resolve(), args.out.resolve())
