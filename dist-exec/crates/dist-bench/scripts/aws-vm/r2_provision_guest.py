"""Fixed SSM recipient and publisher for the guarded R2 loader."""

import base64
import ctypes
import fcntl
import hashlib
import json
import os
import re
import resource
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path

RUN = Path("/run")
BOOT = Path("/proc/sys/kernel/random/boot_id")
MOUNTS = Path("/proc/self/mountinfo")
UUID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
REGION = "us-east-2"
MAX_CIPHERTEXT = 16384
RENAME_NOREPLACE = 1
AWS_ENV = {
    "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
    "AWS_MAX_ATTEMPTS": "1",
    "AWS_PAGER": "",
    "AWS_CLI_AUTO_PROMPT": "off",
}
GUEST_ENV = dict(
    AWS_ENV,
    PATH="/usr/sbin:/usr/bin:/sbin:/bin:/usr/local/bin",
    AWS_CONFIG_FILE="/dev/null",
    AWS_SHARED_CREDENTIALS_FILE="/dev/null",
)


def require(condition):
    if not condition:
        raise ValueError("R2 provisioner validation failed")


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def encode(value):
    return json.dumps(value, separators=(",", ":")).encode()


def remaining(binding):
    seconds = binding["expires_unix"] - time.time()
    require(0 < seconds <= 300)
    return seconds


def validate_binding(binding):
    for key, pattern in {
        "aws_account": r"[0-9]{12}",
        "bucket": r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]",
        "prefix": r"(?:[A-Za-z0-9_-][A-Za-z0-9_.-]*/)+",
        "instance_id": r"i-(?:[0-9a-f]{8}|[0-9a-f]{17})",
        "boot_id": UUID,
        "nonce": r"[0-9a-f]{32}",
        "transfer": r"[0-9a-f]{32}",
        "endpoint": r"https://[0-9a-f]{32}(?:\.[a-z]{2})?\.r2\.cloudflarestorage\.com",
    }.items():
        require(re.fullmatch(pattern, binding[key]))
    require(len(binding["prefix"]) <= 900 and type(binding["expires_unix"]) is int)
    remaining(binding)


def validate_env(env, endpoint):
    required = {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ENDPOINT_URL_S3"}
    require(
        isinstance(env, dict)
        and required <= env.keys() <= required | {"AWS_SESSION_TOKEN"}
    )
    require(env["AWS_ENDPOINT_URL_S3"] == endpoint)
    require(
        all(
            isinstance(value, str) and re.fullmatch(r"[!-~]{1,2048}", value)
            for value in env.values()
        )
    )


def object_args(binding):
    key = f"{binding['prefix']}axon-r2-{binding['nonce']}-{binding['transfer']}.cms"
    return [
        "--bucket",
        binding["bucket"],
        "--key",
        key,
        "--expected-bucket-owner",
        binding["aws_account"],
    ]


def loader_path(binding, wait=False):
    require(os.geteuid() == 0 and BOOT.read_text().strip() == binding["boot_id"])
    require(
        any(
            fields[4] == str(RUN) and fs.split()[0] == "tmpfs"
            for line in MOUNTS.read_text().splitlines()
            for mount, fs in [line.split(" - ", 1)]
            for fields in [mount.split()]
        )
    )
    remaining(binding)
    path = RUN / f"axon-r2-{binding['nonce']}"
    while True:
        try:
            require(private_directory(path.lstat()))
            return path
        except FileNotFoundError:
            if not wait:
                raise
            time.sleep(min(1, remaining(binding)))


def private_directory(metadata):
    return (
        stat.S_ISDIR(metadata.st_mode)
        and stat.S_IMODE(metadata.st_mode) == 0o700
        and (metadata.st_uid == metadata.st_gid == 0)
    )


def guest_run(binding, *command, body=None):
    return subprocess.run(
        command,
        input=body if body is not None else b"",
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=True,
        env=GUEST_ENV,
        timeout=min(20, remaining(binding)),
    ).stdout


def prepare(binding, state):
    state.mkdir(mode=0o700)
    try:
        # Arm independent expiry before creating any private material.
        guest_run(
            binding,
            "systemd-run",
            "--quiet",
            f"--on-active={binding['expires_unix'] - int(time.time())}s",
            "--timer-property=AccuracySec=1s",
            "/bin/rm",
            "-rf",
            "--",
            str(state),
        )
        cert = guest_run(
            binding,
            "openssl",
            "req",
            "-new",
            "-x509",
            "-newkey",
            "rsa:3072",
            "-nodes",
            "-subj",
            "/CN=Axon ephemeral R2 recipient",
            "-days",
            "1",
            "-keyout",
            str(state / "key.pem"),
            "-outform",
            "DER",
        )
        (state / "binding.json").write_bytes(encode(binding))
        remaining(binding)
        return {
            "binding": binding,
            "certificate": base64.b64encode(cert).decode("ascii"),
        }
    except BaseException:
        shutil.rmtree(state, ignore_errors=True)
        raise


def rename_noreplace(source_dir, target_dir):
    renameat2 = ctypes.CDLL(None, use_errno=True).renameat2
    name = b"credentials.json"
    if renameat2(source_dir, name, target_dir, name, RENAME_NOREPLACE) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))


def publish(binding, state, loader, digest):
    require(re.fullmatch(r"[0-9a-f]{64}", digest))
    fd = os.open(state, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        require(private_directory(os.fstat(fd)))
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(json.loads((state / "binding.json").read_bytes()) == binding)
        ciphertext = state / "ciphertext.cms"
        key = state / "key.pem"
        staged = state / "credentials.json"
        require(key.is_file())
        try:
            guest_run(
                binding,
                "aws",
                "--region",
                REGION,
                "--output",
                "json",
                "s3api",
                "get-object",
                *object_args(binding),
                "--range",
                f"bytes=0-{MAX_CIPHERTEXT}",
                str(ciphertext),
            )
            with ciphertext.open("rb") as source:
                encrypted = source.read(MAX_CIPHERTEXT + 1)
            require(
                len(encrypted) <= MAX_CIPHERTEXT
                and hashlib.sha256(encrypted).hexdigest() == digest
            )
            body = guest_run(
                binding,
                "openssl",
                "cms",
                "-decrypt",
                "-binary",
                "-inform",
                "DER",
                "-inkey",
                str(key),
                body=encrypted,
            )
            payload = json.loads(body, object_pairs_hook=unique_object)
            require(
                set(payload) == {"binding", "env"} and payload["binding"] == binding
            )
            validate_env(payload["env"], binding["endpoint"])
            envelope = {
                name: binding[name]
                for name in ("instance_id", "boot_id", "nonce", "expires_unix")
            }
            envelope["env"] = payload["env"]
            body = encode(envelope)
            require(len(body) <= 8192)
            stage_fd = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(stage_fd, "wb") as handle:
                os.fchown(handle.fileno(), 0, 0)
                handle.write(body)
            key.unlink()
            require(loader_path(binding) == loader)
            target_fd = os.open(loader, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                require(private_directory(os.fstat(target_fd)))
                rename_noreplace(fd, target_fd)
            finally:
                os.close(target_fd)
        finally:
            for path in (key, ciphertext, staged):
                path.unlink(missing_ok=True)
    finally:
        os.close(fd)
    return {"published": binding["transfer"], "sha256": digest}


def main():
    try:
        os.umask(0o077)
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        operation, public = sys.argv[1:]
        args = json.loads(public, object_pairs_hook=unique_object)
        binding = args["binding"]
        validate_binding(binding)
        loader = loader_path(binding, wait=operation == "prepare")
        state = RUN / f"axon-r2-provision-{binding['nonce']}"
        if operation == "prepare":
            result = prepare(binding, state)
        else:
            require(operation == "publish")
            result = publish(binding, state, loader, args["sha256"])
        print(encode(result).decode("ascii"), flush=True)
    except Exception:  # noqa: BLE001 - guest errors may contain private payload data
        sys.exit("R2 provisioner guest operation failed")


if __name__ == "__main__":
    main()
