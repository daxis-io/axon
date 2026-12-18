"""Provision one already-guarded Axon benchmark boot."""

import argparse
import base64
import getpass
import hashlib
import json
import os
import re
import resource
import secrets
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import warnings
from pathlib import Path

from r2_provision_guest import (
    AWS_ENV,
    MAX_CIPHERTEXT,
    REGION,
    UUID,
    encode,
    object_args,
    remaining,
    require,
    unique_object,
    validate_binding,
    validate_env,
)

DOCUMENT = "AWS-RunShellScript"
GUEST = Path(__file__).with_name("r2_provision_guest.py")


def aws(*args, timeout=12, allow_invocation_lag=False):
    result = subprocess.run(
        ["aws", "--region", REGION, "--output", "json", *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
        timeout=timeout,
        env=os.environ | AWS_ENV,
    )
    if result.returncode:
        if allow_invocation_lag and b"(InvocationDoesNotExist)" in result.stderr:
            return {}
        raise RuntimeError("AWS request failed")
    return json.loads(result.stdout or b"{}")


def invoke(operation, binding, digest=None):
    public = {"binding": binding}
    if digest is not None:
        public["sha256"] = digest
    command = shlex.join(
        ["python3", "-I", "-", operation, encode(public).decode("ascii")]
    )
    parameters = {
        "commands": [
            f"{command} <<'AXON_R2_PROVISION_PY'\n{GUEST.read_text()}\nAXON_R2_PROVISION_PY"
        ],
        "executionTimeout": [str(max(1, int(remaining(binding))))],
    }
    instance = binding["instance_id"]
    command_id = aws(
        "ssm",
        "send-command",
        "--document-name",
        DOCUMENT,
        "--instance-ids",
        instance,
        "--parameters",
        encode(parameters).decode("ascii"),
        "--timeout-seconds",
        str(max(30, int(remaining(binding)))),
        timeout=min(12, remaining(binding)),
    )["Command"]["CommandId"]
    require(re.fullmatch(UUID, command_id))
    print(f"SSM {operation} command {command_id}", file=sys.stderr, flush=True)
    while True:
        result = aws(
            "ssm",
            "get-command-invocation",
            "--command-id",
            command_id,
            "--instance-id",
            instance,
            timeout=min(12, remaining(binding)),
            allow_invocation_lag=True,
        )
        if result:
            require(
                (
                    result["CommandId"],
                    result["InstanceId"],
                    result["DocumentName"],
                    result["PluginName"],
                )
                == (command_id, instance, DOCUMENT, "aws:runShellScript")
            )
            if result["Status"] == "Success":
                require(
                    result["ResponseCode"] == 0
                    and not result.get("StandardErrorContent")
                )
                remaining(binding)
                return json.loads(
                    result["StandardOutputContent"], object_pairs_hook=unique_object
                )
            require(result["Status"] in {"Pending", "InProgress", "Delayed"})
        time.sleep(min(1, remaining(binding)))


def encrypt(binding, env, reply, directory):
    require(set(reply) == {"binding", "certificate"} and reply["binding"] == binding)
    cert = base64.b64decode(reply["certificate"], validate=True)
    require(0 < len(cert) <= 4096)
    recipient = directory / "recipient.der"
    recipient.write_bytes(cert)
    return subprocess.run(
        [
            "openssl",
            "cms",
            "-encrypt",
            "-binary",
            "-aes-256-gcm",
            "-outform",
            "DER",
            "-inform",
            "DER",
            "-recip",
            str(recipient),
            "-keyopt",
            "rsa_padding_mode:oaep",
            "-keyopt",
            "rsa_oaep_md:sha256",
            "-keyopt",
            "rsa_mgf1_md:sha256",
        ],
        input=encode({"binding": binding, "env": env}),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=min(12, remaining(binding)),
        check=True,
    ).stdout


def delete_match(result):
    version = result.get("VersionId")
    if version not in (None, "null"):
        require(isinstance(version, str) and re.fullmatch(r"[!-~]{1,1024}", version))
        return [f"--version-id={version}"]
    etag = result["ETag"]
    require(isinstance(etag, str) and re.fullmatch(r'"[A-Za-z0-9._-]{1,256}"', etag))
    return ["--if-match", etag] + (["--version-id=null"] if version == "null" else [])


def reconcile_upload(objects, metadata, digest, readback):
    # A timeout can precede the commit. Absence and denied reads leave ownership unresolved.
    for attempt in range(3):
        if attempt:
            time.sleep(0.5)
        readback.unlink(missing_ok=True)
        try:
            result = aws(
                "s3api",
                "get-object",
                *objects,
                "--range",
                f"bytes=0-{MAX_CIPHERTEXT}",
                str(readback),
                timeout=3,
            )
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
            continue
        require(result.get("Metadata") == metadata)
        with readback.open("rb") as source:
            ciphertext = source.read(MAX_CIPHERTEXT + 1)
        require(
            len(ciphertext) <= MAX_CIPHERTEXT
            and hashlib.sha256(ciphertext).hexdigest() == digest
        )
        return delete_match(result)
    return None


def provision(binding, env):
    stage = "AWS account validation"
    upload = "not attempted"
    publication = "not attempted"
    objects = object_args(binding)
    uri = f"s3://{binding['bucket']}/{objects[3]}"
    match = None
    try:
        try:
            require(
                aws("sts", "get-caller-identity", timeout=min(12, remaining(binding)))[
                    "Account"
                ]
                == binding["aws_account"]
            )
            stage = "guest preparation (guest state may remain until expiry)"
            reply = invoke("prepare", binding)
            with tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                stage = "envelope encryption"
                ciphertext = encrypt(binding, env, reply, directory)
                require(0 < len(ciphertext) <= MAX_CIPHERTEXT)
                digest = hashlib.sha256(ciphertext).hexdigest()
                path = directory / "envelope.cms"
                path.write_bytes(ciphertext)
                stage = "ciphertext upload"
                print(
                    f"Ciphertext object: {uri} SHA-256: {digest}",
                    file=sys.stderr,
                    flush=True,
                )
                timeout = min(12, remaining(binding))
                metadata = {"axon-r2-owner": secrets.token_hex(32)}
                upload = "upload unresolved"
                try:
                    put = aws(
                        "s3api",
                        "put-object",
                        *objects,
                        "--if-none-match",
                        "*",
                        "--metadata",
                        encode(metadata).decode("ascii"),
                        "--body",
                        str(path),
                        timeout=timeout,
                    )
                    match = delete_match(put)
                except (Exception, KeyboardInterrupt):
                    match = reconcile_upload(
                        objects, metadata, digest, directory / "readback.cms"
                    )
                    raise
                upload = "confirmed"
            stage = "guest publication"
            publication = "unknown"
            require(
                invoke("publish", binding, digest)
                == {"published": binding["transfer"], "sha256": digest}
            )
            publication = "confirmed"
        finally:
            if match is not None:
                try:
                    deleted = aws("s3api", "delete-object", *objects, *match)
                    require(not deleted.get("DeleteMarker"))
                except (Exception, KeyboardInterrupt):  # noqa: BLE001 - keep provider output private
                    upload = "cleanup unconfirmed"
                else:
                    upload = "cleanup confirmed"
        if upload != "cleanup confirmed":
            stage = "ciphertext cleanup"
            raise RuntimeError
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report only public attempt state
        print(
            f"R2 provisioner stopped during {stage}. Publication: {publication}. S3: {upload}. Object: {uri}",
            file=sys.stderr,
        )
        return 1
    print(
        "R2 credential file publication and ciphertext cleanup confirmed. Check the launcher receipt for readiness."
    )
    return 0


def secret_input():
    if sys.stdin.isatty():
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            line = getpass.getpass(
                "R2 credential env JSON (hidden): ", stream=sys.stderr
            )
    else:
        line = sys.stdin.readline(8193)
    require(0 < len(line) <= 8192)
    return json.loads(line, object_pairs_hook=unique_object)


def interrupt(_signum, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instance-id", required=True)
    parser.add_argument("--boot-id", required=True)
    parser.add_argument("--nonce", required=True)
    parser.add_argument("--until-unix", dest="expires_unix", type=int, required=True)
    parser.add_argument("--inputs-bucket", dest="bucket", required=True)
    parser.add_argument("--inputs-prefix", dest="prefix", required=True)
    parser.add_argument("--expected-r2-endpoint", dest="endpoint", required=True)
    binding = vars(parser.parse_args())
    try:
        os.umask(0o077)
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        signal.signal(signal.SIGTERM, interrupt)
        binding.update(
            aws_account=os.environ.get("AWS_ACCOUNT_ID", ""),
            transfer=secrets.token_hex(16),
        )
        validate_binding(binding)
        require(
            binding["instance_id"]
            in {
                i.strip()
                for i in os.environ.get("AXON_BASELINE_INSTANCE_IDS", "").split(",")
            }
        )
        env = secret_input()
        validate_env(env, binding["endpoint"])
        remaining(binding)
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - report only public attempt state
        sys.exit("R2 provisioner rejected its inputs")
    sys.exit(provision(binding, env))


if __name__ == "__main__":
    main()
