"""One production-profile build of the prepared semantic consumer. Keep partial outputs."""

import hashlib
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path


def main(consumer, target):
    target = target.resolve()
    for name, digest in (
        (
            "Cargo.toml",
            "7d093f890147422d0e087654f18cca43b264d1285f83a2d632a789e21533107d",
        ),
        (
            "Cargo.lock",
            "66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3",
        ),
    ):
        if hashlib.sha256((consumer / name).read_bytes()).hexdigest() != digest:
            sys.exit(f"unexpected semantic consumer {name}")
    target.mkdir()  # A fresh proof target protects the retained release cdylib.
    gib = 1024**3
    if shutil.disk_usage(target).free < 20 * gib:
        sys.exit("need 5 GiB for the target plus a 15 GiB free-space reserve")

    env = dict(
        os.environ, CARGO_TARGET_DIR=str(target), CARGO_PROFILE_RELEASE_OPT_LEVEL="z"
    )
    cmd = [
        "cargo",
        "+1.91.1",
        "build",
        "--frozen",
        "--release",
        "--features",
        "facade",
        "--lib",
        "--target",
        "wasm32-unknown-unknown",
        "-j",
        "3",
    ]
    proc = subprocess.Popen(cmd, cwd=consumer, env=env, start_new_session=True)
    deadline = time.monotonic() + 2400
    try:
        while True:
            try:
                return proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                kib = int(subprocess.check_output(["du", "-sk", target]).split()[0])
                if (
                    kib * 1024 > 5 * gib
                    or shutil.disk_usage(target).free < 15 * gib
                    or time.monotonic() > deadline
                ):
                    sys.exit("build stopped at target, disk reserve or 40-minute limit")
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait()


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: build_z.py SEMANTIC_CONSUMER NEW_TARGET")
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2])))
