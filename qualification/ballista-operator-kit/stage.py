"""Build no-network Worker bundles around the exact owner-supplied scan build."""

import argparse
from pathlib import Path
import shutil
import subprocess
import tempfile

from model import FIXTURE, HERE, LOCKDOWN_ENV, ROOT, SCAN, SETUP, WORKER_FILES, WORKERS, checkout_matches, digest, read_json, require, write_private


def git(*args):
    result = subprocess.run(
        ["/usr/bin/git", "-c", "core.hooksPath=/dev/null", *args], cwd=ROOT, capture_output=True,
        env={**LOCKDOWN_ENV, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}, timeout=10,
    )
    require(result.returncode == 0, "approved Git source is unavailable")
    return result.stdout


def stage(scan, esbuild, out, commit):
    checkout_matches(commit, merged=False)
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
    inputs = [*(WORKERS / name for name in ("door.mjs", "leaf.mjs", "stop.mjs", "contract.mjs",
                                           "observe.mjs", "outbound.mjs")),
              SETUP / "Expected.json", SETUP / "bindings.json",
              HERE.parent / "offline-width-one-worker-bridge" / "wire.mjs"]
    inputs.extend(ROOT / "dist-exec" / "crates" / "front-door" / "worker" / "src" / name
                  for name in ("lib.js", "private-core.js"))
    for item in inputs:
        target = source / item.relative_to(ROOT)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(git("show", commit + ":" + item.relative_to(ROOT).as_posix()))
    entry = WORKERS.relative_to(ROOT)
    (source / entry / "leaf-build").mkdir()
    for name in SCAN:
        shutil.copyfile(scan / name, source / entry / "leaf-build" / name)
    for name in sorted(WORKER_FILES):
        process = subprocess.run(
            [str(esbuild), str(entry / name.replace(".js", ".mjs")), "--bundle", "--format=esm",
             "--platform=browser", "--external:cloudflare:workers", "--external:*.wasm", "--log-level=error",
             "--outfile=../workers/" + name],
            env=LOCKDOWN_ENV, cwd=source, capture_output=True, timeout=30,
        )
        require(process.returncode == 0, f"offline bundle build failed: {name}")
    write_private(out / "pins.json", {
        "worker_commit": commit, "esbuild_sha256": digest(esbuild.read_bytes()),
        "worker_sha256": {name: digest((out / "workers" / name).read_bytes()) for name in sorted(WORKER_FILES)},
        "scan_sha256": SCAN, "fixture_sha256": {k: v["sha256"] for k, v in FIXTURE.items()},
    })


def verify_workers(plan, inputs, esbuild):
    expected = {key: plan.data[key] for key in ("worker_commit", "esbuild_sha256", "worker_sha256",
                                               "scan_sha256", "fixture_sha256")}
    require(read_json(inputs / "pins.json") == expected, "staged Worker provenance differs from the manifest")
    require(digest(esbuild.read_bytes()) == expected["esbuild_sha256"], "esbuild digest differs from the manifest")
    with tempfile.TemporaryDirectory(prefix="ballista-rebuild-", dir=inputs.parent) as scratch:
        rebuilt = Path(scratch) / "rebuilt"
        stage(inputs / "scan", esbuild, rebuilt, plan.data["commit"])
        require(read_json(rebuilt / "pins.json") == expected, "Worker bundles differ from the approved commit rebuild")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scan-build", type=Path, required=True)
    parser.add_argument("--esbuild", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    commit = git("rev-parse", "HEAD").decode().strip()
    stage(args.scan_build.resolve(), args.esbuild.resolve(), args.out.resolve(), commit)
