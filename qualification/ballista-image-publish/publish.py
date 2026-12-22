"""Verify and publish one qualified Ballista image."""
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener


REPO = "daxis-io/axon"
PACKAGE = "daxis-io/axon-ballista"
IMAGE = "ghcr.io/" + PACKAGE
CONFIRMATION = "PUBLISH AXON BALLISTA PUBLICLY"
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
MANIFEST_TYPES = (
    "application/vnd.docker.distribution.manifest.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def gate(env):
    require(env.get("GITHUB_REPOSITORY") == REPO and env.get("GITHUB_REF") == "refs/heads/main"
            and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch", "Dispatch from daxis-io/axon main")
    require(env.get("GITHUB_RUN_ATTEMPT") == "1", "Publishing requires a fresh dispatch (run attempt 1)")
    reviewed = env.get("REVIEWED_SHA", "")
    require(SHA.fullmatch(reviewed) and reviewed == env.get("GITHUB_SHA"), "Reviewed SHA must equal github.sha")
    require(DIGEST.fullmatch(env.get("EXPECTED_CONFIG", "")), "Expected config must be a lowercase sha256 digest")
    require(env.get("CONFIRMATION") == CONFIRMATION, "Typed confirmation does not match")
    run = env.get("GITHUB_RUN_ID", "")
    require(re.fullmatch(r"[1-9][0-9]{0,19}", run), "Invalid run ID")
    return f"{reviewed}-run-{run}"


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def verify(manifest_bytes, config_bytes, expected_config, expected_manifest=None):
    manifest_digest = digest(manifest_bytes)
    if expected_manifest is not None:
        require(manifest_digest == expected_manifest, "Manifest digest differs from qualified image")
    manifest = json.loads(manifest_bytes)
    require(manifest["schemaVersion"] == 2 and manifest.get("mediaType") in MANIFEST_TYPES
            and isinstance(manifest.get("layers"), list) and manifest["layers"], "Expected a single image manifest")
    config = manifest["config"]
    require(config["digest"] == digest(config_bytes) == expected_config and config["size"] == len(config_bytes),
            "Config digest or size differs from qualified image")
    platform = json.loads(config_bytes)
    require((platform.get("os"), platform.get("architecture")) == ("linux", "amd64"), "Expected linux/amd64")
    return manifest_digest


def verify_dir(directory, expected_config, expected_manifest=None):
    require(DIGEST.fullmatch(expected_config), "Invalid config digest")
    return verify((directory / "manifest.json").read_bytes(),
                  (directory / expected_config.removeprefix("sha256:")).read_bytes(),
                  expected_config, expected_manifest)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def require_absent(tag, basic_auth, open_request):
    params = urlencode({"service": "ghcr.io", "scope": f"repository:{PACKAGE}:pull,push"})
    token_request = Request("https://ghcr.io/token?" + params, headers={"Authorization": "Basic " + basic_auth})
    try:
        with open_request(token_request, timeout=20) as response:
            bearer = json.loads(response.read(65536))["token"]
    except HTTPError as error:
        with error:
            raise ValueError(f"GHCR token request failed (HTTP {error.code})") from error
    request = Request(f"https://ghcr.io/v2/{PACKAGE}/manifests/{tag}", headers={
        "Authorization": "Bearer " + bearer,
        "Accept": ", ".join((*MANIFEST_TYPES, "application/vnd.oci.image.index.v1+json",
                             "application/vnd.docker.distribution.manifest.list.v2+json")),
    })
    try:
        with open_request(request, timeout=20):
            raise ValueError("Publication tag already exists")
    except HTTPError as error:
        with error:
            require(error.code == 404, "GHCR did not confirm tag absence")
            codes = [entry["code"] for entry in json.loads(error.read(65536))["errors"]]
        require(codes in (["MANIFEST_UNKNOWN"], ["NAME_UNKNOWN"]), "GHCR did not confirm tag absence")


def publish(directory, receipt, env):
    tag = gate(env)
    expected_config = env["EXPECTED_CONFIG"]
    manifest_digest = verify_dir(directory, expected_config, env["QUALIFIED_MANIFEST"])
    ref = f"{IMAGE}:{tag}"
    auth = base64.b64encode(f"{env['GITHUB_ACTOR']}:{env['GHCR_TOKEN']}".encode()).decode()
    require_absent(tag, auth, build_opener(NoRedirect()).open)
    with tempfile.TemporaryDirectory() as tmp:
        authfile = Path(tmp) / "auth.json"
        authfile.write_text(json.dumps({"auths": {"ghcr.io": {"auth": auth}}}))
        authfile.chmod(0o600)
        command = ["skopeo", "copy", "--preserve-digests", "--dest-authfile", str(authfile)]
        subprocess.run([*command, "dir:" + str(directory), "docker://" + ref], check=True, timeout=240)
        inspect = ["skopeo", "inspect", "--authfile", str(authfile), "--raw"]
        try:
            remote_manifest = subprocess.check_output([*inspect, "docker://" + ref], timeout=30)
            remote_config = subprocess.check_output([*inspect, "--config", "docker://" + IMAGE + "@" + manifest_digest],
                                                    timeout=30)
            verify(remote_manifest, remote_config, expected_config, manifest_digest)
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
            raise ValueError(f"Readback failed for {ref} (expected manifest {manifest_digest}): {error}") from error
    result = {"image": IMAGE, "tag": tag, "manifest_digest": manifest_digest,
              "config_digest": expected_config, "platform": "linux/amd64",
              "commit": env["REVIEWED_SHA"], "run_id": env["GITHUB_RUN_ID"]}
    receipt.write_text(json.dumps(result, indent=2) + "\n")
    with Path(env["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        summary.write(f"### Published Ballista image\n\n"
                      f"- Tag `{ref}`\n"
                      f"- Pull reference `{IMAGE}@{manifest_digest}`\n"
                      f"- Config `{expected_config}`\n"
                      "- Platform `linux/amd64`\n")


if __name__ == "__main__":
    try:
        command, *args = sys.argv[1:]
        if command == "gate":
            print(gate(os.environ))
        elif command == "verify":
            print(verify_dir(Path(args[0]), args[1], *args[2:]))
        elif command == "publish":
            publish(*map(Path, args), os.environ)
        else:
            raise ValueError("Unknown command")
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"Ballista publication refused: {error}")
