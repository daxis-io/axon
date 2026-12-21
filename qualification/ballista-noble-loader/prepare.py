"""Only download step. Pinned sizes, no archive extraction or credential diagnostics."""
import datetime as dt
import gzip
import hashlib
import json
import lzma
import os
from pathlib import Path
import re
import shutil
import sys
import tarfile
import urllib.error
import urllib.parse
import urllib.request
import zipfile

import pins

HERE = Path(__file__).resolve().parent
GITHUB = "https://api.github.com/repos/" + pins.REPO
DOCKER = "https://registry-1.docker.io/v2/library/ubuntu/"
OCI_MANIFEST = "application/vnd.oci.image.manifest.v1+json"
OCI_CONFIG = "application/vnd.oci.image.config.v1+json"
OCI_LAYER = "application/vnd.oci.image.layer.v1.tar+gzip"


def require(cond, code):
    if not cond:
        raise ValueError(code)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_pin(path, pin):
    with path.open("rb") as f:
        require(path.stat().st_size == pin[0] and hashlib.file_digest(f, "sha256").hexdigest() == pin[1],
                "PIN_MISMATCH")


def record(report, **value):
    part = report / "prep.json.tmp"
    part.write_text(json.dumps(value, sort_keys=True) + "\n")
    part.replace(report / "prep.json")


def review(event, head, checkout, env):
    require(env.get("GITHUB_REPOSITORY") == pins.REPO and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
            and env.get("GITHUB_REF") == "refs/heads/main", "WRONG_DISPATCH")
    require(env.get("GITHUB_RUN_ATTEMPT") == "1", "RUN_ATTEMPT")
    require(re.fullmatch(r"[0-9a-f]{40}", head) and checkout == head and env.get("GITHUB_SHA") == head,
            "WRONG_CHECKOUT")
    require(event.get("inputs", {}).get("reviewed_sha") == head, "WRONG_REVIEW_SHA")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())


def request(url, headers=None, redirect_hosts=None):
    try:
        return OPENER.open(urllib.request.Request(url, headers=headers or {}, method="GET"), timeout=30)
    except urllib.error.HTTPError as exc:
        with exc:
            require(redirect_hosts and exc.code in (302, 307, 308), "HTTP_REQUEST_FAILED")
            dest = urllib.parse.urlsplit(exc.headers.get("Location", ""))
            require(dest.scheme == "https" and not dest.username and not dest.password and not dest.port
                    and dest.hostname and redirect_hosts(dest.hostname), "UNAPPROVED_REDIRECT")
        return request(dest.geturl())  # No Authorization header in the redirect.


def git_host(host):
    return host == "results-receiver.actions.githubusercontent.com" or host.endswith(".blob.core.windows.net")


def docker_host(host):
    return host in ("production.cloudflare.docker.com", "production.cloudfront.docker.com") or bool(
        re.fullmatch(r"docker-images-prod(?:\.[0-9a-f]+)?\.r2\.cloudflarestorage\.com", host))


def small_json(url, headers=None):
    with request(url, headers) as src:
        raw = src.read(65537)
    require(len(raw) <= 65536, "METADATA_LIMIT")
    return json.loads(raw)


def stream(src, path, exact, limit, expected_hash=None):
    count = 0
    digest = hashlib.sha256()
    with path.open("xb") as out:
        while b := src.read(min(pins.MIB, limit - count + 1)):
            count += len(b)
            require(count <= limit, "BODY_LIMIT")
            out.write(b)
            digest.update(b)
    require(exact is None or count == exact, "WRONG_SIZE")
    require(expected_hash is None or digest.hexdigest() == expected_hash, "WRONG_DIGEST")


def artifact(tmp, token):
    headers = {"Authorization": "Bearer " + token, "Accept": "application/vnd.github+json"}
    url = GITHUB + f"/actions/artifacts/{pins.ARTIFACT_ID}"
    run = small_json(GITHUB + f"/actions/runs/{pins.SOURCE_RUN}/attempts/1", headers)
    require(run["id"] == pins.SOURCE_RUN and run["head_sha"] == pins.SOURCE_HEAD and
            run["run_attempt"] == 1 and run["conclusion"] == "success" and
            run["repository"]["id"] == pins.REPO_ID, "WRONG_ARTIFACT_RUN")
    info = small_json(url, headers)
    require(info["id"] == pins.ARTIFACT_ID and info["name"] == pins.ARTIFACT_NAME and
            info["size_in_bytes"] == pins.ZIP[0] and info["digest"] == "sha256:" + pins.ZIP[1] and
            info["workflow_run"]["id"] == pins.SOURCE_RUN and info["workflow_run"]["head_sha"] == pins.SOURCE_HEAD,
            "WRONG_ARTIFACT")
    require(not info["expired"] and dt.datetime.fromisoformat(info["expires_at"].replace("Z", "+00:00"))
            > dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=3), "ARTIFACT_EXPIRED_OR_TOO_CLOSE")
    with request(url + "/zip", headers, git_host) as src:
        stream(src, tmp / "elf.zip", pins.ZIP[0], pins.ZIP[0], pins.ZIP[1])
    return info["expires_at"]


def unpack_artifact(tmp, keep_archive=False):
    with zipfile.ZipFile(tmp / "elf.zip") as z:
        infos = z.infolist()
        require({i.filename for i in infos} == {"ARCHIVE.sha256", "axon-ballista-spike.tar.xz"} and
                len(infos) == 2 and all(i.file_size <= pins.XZ_MAX for i in infos) and
                z.getinfo("ARCHIVE.sha256").file_size <= 128, "ZIP_MEMBERSHIP")
        require(z.read("ARCHIVE.sha256").decode("ascii").split() ==
                [pins.XZ, "axon-ballista-spike.tar.xz"], "XZ_METADATA")
        with z.open("axon-ballista-spike.tar.xz") as src:
            stream(src, tmp / "elf.tar.xz", None, pins.XZ_MAX, pins.XZ)
    if keep_archive:
        (tmp / "elf.zip").unlink()
        return
    with lzma.open(tmp / "elf.tar.xz", "rb") as decoded, tarfile.open(fileobj=decoded, mode="r|") as t:
        member = t.next()
        require(member and member.isfile() and member.name == "axon-ballista-spike" and
                member.size == pins.ELF[0], "WRONG_ELF_MEMBER")
        with t.extractfile(member) as src:
            stream(src, tmp / "axon-ballista-spike", pins.ELF[0], pins.ELF[0], pins.ELF[1])
        ident = t.next()
        require(ident and ident.isfile() and ident.name == "build-identity.json" and ident.size <= 1024,
                "WRONG_IDENTITY_MEMBER")
        require(json.load(t.extractfile(ident)) == pins.SOURCE_BUILD and t.next() is None, "WRONG_ELF_BUILD")
    (tmp / "elf.zip").unlink()
    (tmp / "elf.tar.xz").unlink()


def materials(tmp):
    raw = (HERE / "noble-index.json").read_bytes()
    require(len(raw) == 6688 and sha(raw) == pins.INDEX, "NOBLE_INDEX_PIN")
    children = [d for d in json.loads(raw)["manifests"]
                if d.get("platform") == {"os": "linux", "architecture": "amd64"}]
    require(len(children) == 1 and (children[0]["size"], children[0]["digest"]) ==
            (pins.MANIFEST[0], "sha256:" + pins.MANIFEST[1]), "NOBLE_CHILD_PIN")
    bearer = small_json("https://auth.docker.io/token?service=registry.docker.io&scope=repository:library%2Fubuntu:pull")["token"]
    for name, endpoint, pin, media in (("manifest.json", "manifests", pins.MANIFEST, OCI_MANIFEST),
                                       ("config.json", "blobs", pins.CONFIG, OCI_CONFIG),
                                       ("layer.tar.gz", "blobs", pins.LAYER, OCI_LAYER)):
        with request(DOCKER + endpoint + "/sha256:" + pin[1],
                     {"Authorization": "Bearer " + bearer, "Accept": media, "Accept-Encoding": "identity"},
                     docker_host if endpoint == "blobs" else None) as src:
            stream(src, tmp / name, pin[0], pin[0], pin[1])
    verify_materials(tmp)


def verify_materials(tmp):
    for name, pin in (("manifest.json", pins.MANIFEST), ("config.json", pins.CONFIG), ("layer.tar.gz", pins.LAYER)):
        file_pin(tmp / name, pin)
    manifest = json.loads((tmp / "manifest.json").read_bytes())
    config = json.loads((tmp / "config.json").read_bytes())
    require(manifest["schemaVersion"] == 2 and manifest["mediaType"] == OCI_MANIFEST and manifest["config"] ==
            {"size": pins.CONFIG[0], "digest": "sha256:" + pins.CONFIG[1], "mediaType": OCI_CONFIG} and
            manifest["layers"] == [{"size": pins.LAYER[0], "digest": "sha256:" + pins.LAYER[1], "mediaType": OCI_LAYER}],
            "NOBLE_MANIFEST")
    require(config["os"] == "linux" and config["architecture"] == "amd64" and config["rootfs"] ==
            {"type": "layers", "diff_ids": ["sha256:" + pins.DIFF[1]]}, "NOBLE_CONFIG")
    with gzip.open(tmp / "layer.tar.gz", "rb") as raw:
        digest = hashlib.sha256()
        size = 0
        while data := raw.read(min(pins.MIB, pins.DIFF[0] - size + 1)):
            size += len(data)
            require(size <= pins.DIFF[0], "NOBLE_EXPANSION")
            digest.update(data)
    require((size, digest.hexdigest()) == pins.DIFF, "NOBLE_DIFF_ID")


def main(tmp, report, event, head, checkout, keep_archive=False):
    os.umask(0o077)
    stage = "activation"
    try:
        review(json.loads(event.read_bytes()), head, checkout, os.environ)
        require(os.uname().sysname == "Linux" and os.uname().machine == "x86_64", "NOT_NATIVE_LINUX_X64")
        tmp.mkdir()
        require(shutil.disk_usage(tmp).free >= pins.MIN_FREE, "SCRATCH_FLOOR")
        stage = "artifact"
        expires = artifact(tmp, os.environ.pop("PREP_ACTIONS_TOKEN"))
        unpack_artifact(tmp, keep_archive)
        stage = "noble"
        materials(tmp)
        record(report, status="pass", head=head, artifact=pins.ARTIFACT_ID, expires_at=expires,
               elf_sha256=pins.ELF[1], noble_manifest=pins.MANIFEST[1], layer_diff_id=pins.DIFF[1])
        return 0
    except Exception as exc:
        reason = str(exc) if type(exc) is ValueError and re.fullmatch(r"[A-Z_]{3,45}", str(exc)) else "PREP_FAILED"
        record(report, status="fail", stage=stage, code=reason)
        return 1


if __name__ == "__main__":
    require(sys.argv[6:] in ([], ["--keep-archive"]), "PREP_ARGS")
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4], sys.argv[5], len(sys.argv) == 7))
