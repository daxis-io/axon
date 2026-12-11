# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow==22.0.0"]
# ///
"""Replay the exact captured synthetic staging streams and their deployment bindings."""
import base64
import hashlib
import json
from pathlib import Path
import subprocess
import sys

CHECKER = Path(__file__).with_name("check_ipc.py")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def checked(path, sha256):
    data = path.read_bytes()
    require(digest(data) == sha256, "Digest mismatch: " + path.name)
    return data


def decode(ipc, version, phase):
    return subprocess.run(
        [sys.executable, str(CHECKER)],
        input=json.dumps({"ipc": base64.b64encode(ipc).decode(), "version": version, "phase": phase}),
        text=True,
        capture_output=True,
    )


def replay(directory):
    pin = json.loads((directory / "pin.json").read_bytes())
    require(digest(CHECKER.read_bytes()) == pin["checkerSha256"], "Unexpected PyArrow checker")
    verification = json.loads(checked(directory / "verification.json", pin["verificationSha256"]))
    require(verification["status"] == "verified" and all(verification["comparisons"].values()),
            "Incomplete protected-origin verification")
    require(verification["origin"] == pin["origin"]
            and verification["deployment"]["id"] == pin["deploymentId"]
            and verification["deployment"]["stagingCommit"] == pin["brokerCommit"]
            and verification["deployment"]["authority"] == "mock_broker"
            and verification["build"]["sourceCommit"] == pin["buildSource"]
            and verification["build"]["manifestSha256"] == pin["manifestSha256"],
            "Verifier deployment or bundle does not match the evidence pin")
    for name in ("chromium", "firefox", "webkit"):
        browser = json.loads(checked(directory / (name + ".json"), pin["browserReceipts"][name]))
        require(browser["browser"] == name and browser["origin"] == pin["origin"]
                and browser["mode"] == "hosted-staging-test-broker"
                and browser["authority"] == "mock_broker"
                and browser["fixtureRevision"] == verification["fixtureRevision"]
                and browser["identity"]["sourceCommit"] == pin["buildSource"]
                and browser["identity"]["manifestSha256"] == pin["manifestSha256"]
                and browser["stagingVerification"] == {
                    "sha256": pin["verificationSha256"],
                    "stagingCommit": pin["brokerCommit"], "deploymentId": pin["deploymentId"],
                }, "Browser receipt does not describe the pinned deployment and artifact")
        require([run["version"] for run in browser["exactReads"]] == [7, 6], "Unexpected snapshots")
        for run in browser["exactReads"]:
            version = run["version"]
            ipc = checked(directory / f"v{version}.arrow", run["ipc"]["sha256"])
            result = decode(ipc, version, "before" if version == 6 else "approved")
            require(result.returncode == 0 and json.loads(result.stdout) == run["ipc"],
                    "PyArrow replay does not reproduce the hosted IPC receipt")
            wrong_version = decode(ipc, 7 if version == 6 else 6, "approved")
            require(wrong_version.returncode != 0 and
                    "Run IPC values differ from the pinned oracle" in wrong_version.stderr,
                    "PyArrow accepted this stream for the wrong snapshot")
            print(f"{name} v{version}: verified values, schema and four schema controls; wrong snapshot rejected")


if __name__ == "__main__":
    replay(Path(sys.argv[1]))
