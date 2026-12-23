"""Acquire only exact retained binary inputs. The token is used in this process only."""
import datetime as dt
import os
from pathlib import Path
import sys
import tarfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "ballista-noble-loader"))
import prepare as retained
import pins

WORKER = (1793964, "09facf3cc38f90812fcab603abf16359c58506c9ac4574b9ea66b330874c5711")
WORKER_ARTIFACT = 16602725559
WORKER_RUN = 48935764421
WORKER_HEAD = "09245cacb8225a9fbf7aa3e9c9a0ed9904f81ae6"
INPUTS = "2afa1999be2f560a0442f30da4a813fb38cb02273158b4d81c029182f8857cc5"
ELF_RELEASE_ASSET = 923139925
ELF_RELEASE_URL = (f"https://github.com/{pins.REPO}/releases/download/"
                   f"qualification/ballista-elf-50558697070-1/{pins.ARTIFACT_NAME}.zip")
PREP_CODES = {
    "PREP_TOKEN_MISSING", "HTTP_REQUEST_FAILED", "UNAPPROVED_REDIRECT", "METADATA_LIMIT",
    "ELF_RELEASE_PIN", "BODY_LIMIT", "WRONG_SIZE", "WRONG_DIGEST", "ZIP_MEMBERSHIP", "XZ_METADATA",
    "ARTIFACT_EXPIRED_OR_TOO_CLOSE", "NOBLE_INDEX_PIN", "NOBLE_CHILD_PIN",
    "WORKER_RUN_PIN", "WORKER_ARTIFACT_PIN", "INPUT_BUNDLE_PIN", "INPUT_MEMBER",
}


def release_elf(root, headers):
    info = retained.small_json(f"{retained.GITHUB}/releases/assets/{ELF_RELEASE_ASSET}", headers)
    retained.require(info["id"] == ELF_RELEASE_ASSET and info["size"] == pins.ZIP[0]
                     and info["digest"] == "sha256:" + pins.ZIP[1]
                     and info["browser_download_url"] == ELF_RELEASE_URL, "ELF_RELEASE_PIN")
    with retained.request(ELF_RELEASE_URL, redirect_hosts=lambda host: host == "release-assets.githubusercontent.com") as src:
        retained.stream(src, root / "elf.zip", pins.ZIP[0], pins.ZIP[0], pins.ZIP[1])


def tools(root):
    bundle = HERE.parent / "ballista-axon-wasm-linux/inputs.tar.gz"
    retained.require(retained.sha(bundle.read_bytes()) == INPUTS, "INPUT_BUNDLE_PIN")
    target = root / "tools"
    target.mkdir()
    with tarfile.open(bundle) as archive:
        for name in ("package.json", "package-lock.json"):
            item = archive.getmember("tools/" + name)
            retained.require(item.isfile() and item.size < 1024**2, "INPUT_MEMBER")
            (target / name).write_bytes(archive.extractfile(item).read())


def main(root, report, exact_image=False):
    stage = "elf"
    try:
        token = os.environ.pop("PREP_ACTIONS_TOKEN", "")
        retained.require(token, "PREP_TOKEN_MISSING")
        headers = {"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"}
        if exact_image:
            release_elf(root, headers)
            elf_source = {"elf_release_asset": ELF_RELEASE_ASSET, "elf_zip": pins.ZIP[1],
                          "elf_source_run": pins.SOURCE_RUN, "elf_source_artifact": pins.ARTIFACT_ID}
        else:
            elf_source = {"elf_expires": retained.artifact(root, token)}
        retained.unpack_artifact(root, keep_archive=exact_image)
        if exact_image:
            stage = "noble"
            retained.materials(root)
        else:
            (root / "axon-ballista-spike").chmod(0o500)
        stage = "worker"
        base = retained.GITHUB
        url = f"{base}/actions/artifacts/{WORKER_ARTIFACT}"
        run = retained.small_json(f"{base}/actions/runs/{WORKER_RUN}/attempts/1", headers)
        retained.require(run["id"] == WORKER_RUN and run["head_sha"] == WORKER_HEAD and
                         run["conclusion"] == "success" and run["run_attempt"] == 1 and
                         run["repository"]["id"] == pins.REPO_ID, "WORKER_RUN_PIN")
        info = retained.small_json(url, headers)
        expires = dt.datetime.fromisoformat(info["expires_at"].replace("Z", "+00:00"))
        retained.require(info["id"] == WORKER_ARTIFACT and not info["expired"] and
                         expires > dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=3) and
                         info["workflow_run"]["id"] == WORKER_RUN and
                         info["workflow_run"]["head_sha"] == WORKER_HEAD and
                         info["size_in_bytes"] == WORKER[0] and
                         info["digest"] == "sha256:" + WORKER[1], "WORKER_ARTIFACT_PIN")
        with retained.request(url + "/zip", headers, retained.git_host) as src:
            retained.stream(src, root / "worker.zip", WORKER[0], WORKER[0], WORKER[1])
        tools(root)
        retained.record(report, status="pass", elf=pins.ELF[1], **elf_source,
                        worker_zip=WORKER[1], worker_expires=info["expires_at"], **(
                            {"noble_manifest": pins.MANIFEST[1]} if exact_image else {}))
    except Exception as error:
        detail = str(error) if type(error) is ValueError else ""
        retained.record(report, status="fail", stage=stage,
                        code=detail if detail in PREP_CODES else "PREP_FAILED")
        return 1
    return 0


if __name__ == "__main__":
    retained.require(sys.argv[3:] in ([], ["--exact-image"]), "PREP_ARGS")
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2]), len(sys.argv) == 4))
