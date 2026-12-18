"""Wait on one guarded guest boot for a separately provisioned R2 envelope."""

import json
import os
import re
import stat
import sys
import time
from pathlib import Path

BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
RUN = Path("/run")
MOUNTS = Path("/proc/self/mountinfo")
REQUIRED = {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ENDPOINT_URL_S3"}
OPTIONAL = {"AWS_SESSION_TOKEN"}
MAX_BYTES = 8192


def require(condition):
    if not condition:
        raise ValueError("invalid bootstrap")


def unique_object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


def wait_for_credentials(instance, boot, nonce, until):
    require(os.geteuid() == 0 and BOOT_ID.read_text().strip() == boot)
    mounts = (line.split(" - ", 1) for line in MOUNTS.read_text().splitlines())
    require(any(
        len(parts) == 2 and parts[0].split()[4] == str(RUN) and parts[1].split()[0] == "tmpfs"
        for parts in mounts
    ))
    require(re.fullmatch(r"[0-9a-f]{32}", nonce))
    seconds = until - time.time()
    require(0 < seconds <= 300)
    deadline = time.monotonic() + seconds
    directory = RUN / f"axon-r2-{nonce}"
    directory.mkdir(mode=0o700)
    path = directory / "credentials.json"
    try:
        while time.monotonic() < deadline and time.time() < until:
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            except FileNotFoundError:
                time.sleep(min(1, max(0, deadline - time.monotonic())))
                continue
            with os.fdopen(fd, "rb") as credential_file:
                metadata = os.fstat(fd)
                require(stat.S_ISREG(metadata.st_mode) and stat.S_IMODE(metadata.st_mode) == 0o600)
                require(metadata.st_uid == metadata.st_gid == 0 and metadata.st_nlink == 1)
                body = credential_file.read(MAX_BYTES + 1)
            require(len(body) <= MAX_BYTES)
            payload = json.loads(body, object_pairs_hook=unique_object)
            require(set(payload) == {"instance_id", "boot_id", "nonce", "expires_unix", "env"})
            require((payload["instance_id"], payload["boot_id"], payload["nonce"]) == (instance, boot, nonce))
            now = time.time()
            require(type(payload["expires_unix"]) is int and payload["expires_unix"] > now)
            env = payload["env"]
            require(isinstance(env, dict) and REQUIRED <= set(env) <= REQUIRED | OPTIONAL)
            require(all(isinstance(value, str) and re.fullmatch(r"[!-~]{1,2048}", value) for value in env.values()))
            require(re.fullmatch(
                r"https://[0-9a-f]{32}(?:\.[a-z]{2})?\.r2\.cloudflarestorage\.com",
                env["AWS_ENDPOINT_URL_S3"],
            ))
            require(time.monotonic() < deadline and now < until and BOOT_ID.read_text().strip() == boot)
            return env
        raise TimeoutError("bootstrap deadline")
    finally:
        path.unlink(missing_ok=True)
        directory.rmdir()


if __name__ == "__main__":
    instance, boot, nonce, until, command = sys.argv[1:]
    try:
        os.umask(0o077)
        credentials = wait_for_credentials(instance, boot, nonce, int(until))
        env = os.environ.copy()
        for key in ("AWS_SESSION_TOKEN", "AWS_TOKEN"):
            env.pop(key, None)
        env.update(credentials, AWS_REGION="auto", AWS_VIRTUAL_HOSTED_STYLE_REQUEST="false")
        print(f"AXON_R2_BOOTSTRAP_READY {nonce} {boot}", flush=True)
        os.execve("/bin/sh", ["sh", "-c", command], env)
    except (OSError, TypeError, ValueError, KeyError, RecursionError):
        # The guest payload is private, including when JSON parsing fails.
        sys.exit("R2 bootstrap failed")
