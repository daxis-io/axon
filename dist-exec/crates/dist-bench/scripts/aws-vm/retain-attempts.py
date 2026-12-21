"""Export the checksum-bound native receipt from the guarded guest boot."""

import base64
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
# Leave ample room for the 360-attempt matrix and longer supported schedules.
MAX_ATTEMPTS_BYTES = 4 * 1024 * 1024
# Start with the same instance-profile-only environment as the R2 handoff guest.
AWS_ENV = {
    "PATH": "/usr/sbin:/usr/bin:/sbin:/bin:/usr/local/bin",
    "BOTO_CONFIG": "/dev/null",
    "AWS_CONFIG_FILE": "/dev/null",
    "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
    "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
    "AWS_MAX_ATTEMPTS": "1",
    "AWS_PAGER": "",
    "AWS_CLI_AUTO_PROMPT": "off",
}


def retain(boot, account, bucket, key, path, expected):
    if BOOT_ID.read_text().strip() != boot or not re.fullmatch(
        r"/var/tmp/axon-native-baseline\.[A-Za-z0-9]{8}/attempts\.json", path
    ):
        raise ValueError("invalid attempt receipt binding")

    directory = os.open(Path(path).parent, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        parent = os.fstat(directory)
        if parent.st_uid != os.geteuid() or stat.S_IMODE(parent.st_mode) != 0o700:
            raise ValueError("attempt receipt directory is not private")
        fd = os.open(
            "attempts.json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
    finally:
        os.close(directory)

    with os.fdopen(fd, "rb") as source:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("attempt receipt is not a private regular file")
        if not 0 < info.st_size <= MAX_ATTEMPTS_BYTES:
            raise ValueError("attempt receipt size is outside the export limit")
        contents = source.read(MAX_ATTEMPTS_BYTES + 1)
        if len(contents) != info.st_size:
            raise ValueError("attempt receipt size changed while reading")
        digest = hashlib.sha256(contents)
        if digest.hexdigest() != expected:
            raise ValueError("attempt receipt checksum mismatch")
        source.seek(0)
        checksum = base64.b64encode(digest.digest()).decode("ascii")
        # Keep the verified inode open. S3 checks the checksum again on the bytes it receives.
        result = subprocess.run(
            [
                "aws", "--region", "us-east-2", "--output", "json", "s3api", "put-object",
                "--bucket", bucket, "--expected-bucket-owner", account, "--key", key,
                "--if-none-match", "*", "--server-side-encryption", "AES256",
                "--checksum-sha256", checksum, "--body", f"/proc/self/fd/{fd}",
            ],
            env=AWS_ENV, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, pass_fds=(fd,), check=True, timeout=20,
        )
    response = json.loads(result.stdout)
    if response["ChecksumSHA256"] != checksum or response["ServerSideEncryption"] != "AES256":
        raise ValueError("upload response did not confirm checksum and encryption")


if __name__ == "__main__":
    try:
        retain(*sys.argv[1:])
        print(f"AXON_ATTEMPTS_RETAINED {sys.argv[-1]}", flush=True)
    except Exception:
        sys.exit("Native attempt retention unconfirmed")
