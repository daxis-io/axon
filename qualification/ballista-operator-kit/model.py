"""Sealed local inputs, owner approval and an atomic resource journal."""

import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
import pwd
import re
import stat
import subprocess
import tempfile
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
WORKERS = HERE.parent / "ballista-hosted-workers"
SETUP = HERE.parent / "ballista-width-one-bridge" / "setup"
EXPECTED = json.loads((SETUP / "Expected.json").read_bytes())
SCAN = {
    "index.js": "1c43fac5966754611331e37102b9b0ed5a0bcf137d260b092a0bc94c1b8030cf",
    "index_bg.wasm": "c57bbac08e3d56bdd2d34617d254ffcf7e99fadfdd98a1d16a209ac6734d5670",
}
FIXTURE = {obj["path"]: obj for obj in EXPECTED["objects"]}
# PR #349, f1e83ec6, Actions run 51147665017, job 157959531358.
IMAGE_SOURCE = "ghcr.io/daxis-io/axon-ballista"
IMAGE_CONFIG = "sha256:879bee7faa6e0c8e6277f8788dfffcc5e251975e9a4c620b2f273462b4039816"
WORKER_FILES = {"stop.js", "leaf.js", "door.js"}
APPROVALS = {
    "manifest",
    "temporary_resources",
    "credential_policy",
    "one_attempt_600s_expected_1usd",
    "port_diagnostic_setting",
    "exact_cloudflare_image_copy",
    "authenticated_bridge_preview_session",
    "delete_owned_resources",
}
WRANGLER = "4.177.0"
NODE = "22.19.0"
CUTOFF = 600
MIN_TOKEN_LIFETIME = CUTOFF + 2 * 60 * 60
LOCKDOWN_ENV = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "LC_ALL": "C"}


class Refused(Exception):
    """A short, safe refusal without raw service or child-process output."""


class CredentialRejected(Refused):
    """The API rejected the account token."""


class IdentityMismatch(Refused):
    """An exact resource is present but differs from the creation receipt."""


def require(condition, reason):
    if not condition:
        raise Refused(reason)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def contains_secret(raw, secrets):
    return any(secret.encode() in raw or canonical(secret)[1:-1] in raw for secret in secrets if secret)


def read_json(path):
    return json.loads(Path(path).read_bytes())


def timestamp(value):
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(parsed.tzinfo is not None, "timestamp requires a timezone")
    return parsed.timestamp()


def sha(value, length=64):
    return isinstance(value, str) and re.fullmatch(f"[0-9a-f]{{{length}}}", value) is not None


def checkout_matches(commit, *, merged=True):
    def git(*args):
        return subprocess.run(
            ["/usr/bin/git", "-c", "core.hooksPath=/dev/null", *args],
            cwd=ROOT,
            env={**LOCKDOWN_ENV, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"},
            capture_output=True,
            check=False,
            timeout=10,
        )

    require(git("rev-parse", "HEAD").stdout.strip().decode() == commit, "checkout commit mismatch")
    if merged:
        require(git("merge-base", "--is-ancestor", commit, "refs/remotes/origin/main").returncode == 0,
                "commit is not in local origin/main; refresh main independently")
    require(git("diff", "HEAD", "--quiet", "--exit-code").returncode == 0, "tracked checkout is dirty")


class Plan:
    def __init__(self, manifest):
        self.raw = Path(manifest).read_bytes()
        self.digest = digest(self.raw)
        self.data = data = json.loads(self.raw)
        require(set(data) == {"schema", "account", "commit", "run_id", "diagnostic", "image",
                              "worker_sha256", "worker_commit", "esbuild_sha256", "scan_sha256", "fixture_sha256", "wrangler"},
                "unexpected manifest fields")
        require(data["schema"] == 1 and sha(data["account"], 32) and sha(data["commit"], 40)
                and sha(data["run_id"], 16) and type(data["diagnostic"]) is bool, "invalid manifest identity")
        self.account = data["account"]
        prefix = "axon-ballista-" + data["run_id"]
        self.names = {kind: prefix + "-" + kind for kind in ("control", "tables", "output", "stop", "leaf", "door")}
        self.names["app"] = prefix + "-app"
        self.names["bridge"] = prefix + "-bridge"
        self.names["image"] = prefix
        self.image_tag = prefix + ":attempt"
        image = data["image"]
        require(set(image) == {"source", "digest", "config_digest", "build_run", "build_commit"}
                and isinstance(image["digest"], str) and image["digest"].startswith("sha256:")
                and sha(image["digest"][7:]) and sha(image["build_commit"], 40)
                and type(image["build_run"]) is int and image["build_run"] > 0, "invalid image evidence")
        require(image["config_digest"] == IMAGE_CONFIG, "image config pin differs from reviewed #349 build")
        require(image["source"] == IMAGE_SOURCE + "@" + image["digest"],
                "image must be an exact digest for the #357 GHCR package")
        self.registry = "registry.cloudflare.com/" + self.account + "/"
        self.image_ref = self.registry + prefix + "@" + image["digest"]
        self.root = "r2://" + self.names["output"] + "/qualification/"
        self.stop_key = "qualification/_ops/stop.json"
        self.stop_body = canonical({"qualification": data["run_id"], "manifest": self.digest})
        require(data["scan_sha256"] == SCAN, "manifest must pin both rehearsed scan files")
        require(data["fixture_sha256"] == {k: obj["sha256"] for k, obj in FIXTURE.items()},
                "manifest fixture hashes differ from the sealed fixture")
        require(set(data["worker_sha256"]) == WORKER_FILES and all(map(sha, data["worker_sha256"].values())),
                "manifest must pin the three bundled Worker entrypoints")
        require(data["worker_commit"] == data["commit"] and sha(data["esbuild_sha256"]),
                "Worker source commit or esbuild digest mismatch")
        wrangler = data["wrangler"]
        require(set(wrangler) == {"version", "node", "cli_sha256"} and wrangler["version"] == WRANGLER
                and wrangler["node"] == NODE and sha(wrangler["cli_sha256"]), "invalid Wrangler pin")

    def verify_publish_receipt(self, path):
        image = self.data["image"]
        receipt = read_json(path)
        expected = {"image": IMAGE_SOURCE, "manifest_digest": image["digest"], "config_digest": IMAGE_CONFIG,
                    "platform": "linux/amd64", "commit": image["build_commit"], "run_id": str(image["build_run"])}
        require(isinstance(receipt, dict) and all(receipt.get(key) == value for key, value in expected.items()),
                "#357 publish receipt does not match the approved image")

    def files(self, inputs):
        inputs = Path(inputs)
        self.verify_publish_receipt(inputs / "ballista-publish-receipt.json")
        files = {}
        for group, hashes in (("scan", SCAN), ("workers", self.data["worker_sha256"]),
                              ("fixture", self.data["fixture_sha256"])):
            for name, expected in hashes.items():
                data = (inputs / group / name).read_bytes()
                require(digest(data) == expected, f"input digest mismatch: {group}/{name}")
                if group == "fixture":
                    require(len(data) == FIXTURE[name]["size"], f"fixture size mismatch: {name}")
                files[group + "/" + name] = data
        return files

    def fixture_key(self, name):
        return FIXTURE[name]["r2_uri"].split("/", 3)[3]

    def resources(self):
        return [
            ["bucket", self.names[k]] for k in ("control", "tables", "output")
        ] + [
            ["object", f"{self.names['control']}/{self.stop_key}"],
            *[["object", f"{self.names['tables']}/{self.fixture_key(k)}"] for k in FIXTURE],
            ["image", self.image_tag],
            *[["worker", self.names[k]] for k in ("stop", "leaf", "door")],
            ["app", self.names["app"]],
        ]

    def deletion(self):
        return [
            ["app", self.names["app"]],
            *[["worker", self.names[k]] for k in ("door", "leaf", "stop")],
            ["image", self.image_tag],
            *[["object", f"{self.names['tables']}/{self.fixture_key(k)}"] for k in FIXTURE],
            ["object", f"{self.names['control']}/{self.stop_key}"],
            *[["bucket", self.names[k]] for k in ("output", "tables", "control")],
        ]

    def target(self, kind, name):
        account = f"https://api.cloudflare.com/client/v4/accounts/{self.account}"
        if kind == "object":
            bucket, key = name.split("/", 1)
            return f"{account}/r2/buckets/{bucket}/objects/{key}"
        if kind == "bucket":
            return f"{account}/r2/buckets/{name}"
        if kind == "image":
            image, tag = name.split(":")
            return f"https://registry.cloudflare.com/v2/{self.account}/{image}/manifests/{tag}"
        path = "containers/applications" if kind == "app" else "workers/workers"
        return f"{account}/{path}/<journal-id-for-{name}>"

    def dry_run(self):
        return {
            "manifest_sha256": self.digest,
            "pins": self.data,
            "resources": self.resources(),
            "image_copy": {"source": self.data["image"]["source"], "destination": self.registry + self.image_tag,
                           "ghcr_read": "anonymous by default; optional credentials through inherited pipe"},
            "commands": [
                "preflight: verify approved token, account, live usage, inventories, image digest, Worker subdomain",
                "render and verify three private Worker configs; prepare fixed loopback bridge",
                "create buckets; write and read STOP; upload and read back each fixture object",
                "skopeo copy --preserve-digests from approved GHCR digest to exact Cloudflare tag; verify digest",
                "upload STOP, scan and door with their secrets; create and verify standard-1 app by digest",
                "wrangler dev --ip 127.0.0.1 with authenticated remote service binding",
                "GET unused ID; POST proof under STOP; GET no claim and check zero app instances",
                "type exact confirmation; persist attempt and arm detached cutoff; remove STOP and read absence",
                "POST once; GET same ID on loss or timeout; collect available evidence",
                "restore STOP; execute exact deletions below; compare inventories and report separate verdicts",
            ],
            "api_trace": {
                "preflight_reads": [
                    "GET /accounts/" + self.account,
                    "GET /tokens/verify", "GET /tokens/<approved-id>",
                    "GET /workers/subdomain", "GET /workers/scripts", "GET /workers/workers",
                    "GET /workers/durable_objects/namespaces", "GET /containers/usage",
                    "GET /containers/applications", "GET /r2/buckets", "GET registry /v2/_catalog?tags=true",
                    "skopeo inspect --raw --no-creds docker://" + self.data["image"]["source"],
                    "skopeo inspect --raw --config --no-creds docker://" + self.data["image"]["source"],
                ],
                "creation": [
                    *[f"POST /r2/buckets name={name}" for kind, name in self.resources() if kind == "bucket"],
                    *[f"PUT then GET {self.target(kind, name)}" for kind, name in self.resources() if kind == "object"],
                    "POST /containers/registries/registry.cloudflare.com/credentials",
                    "skopeo copy --preserve-digests --src-no-creds --dest-authfile <anonymous-fd> docker://"
                    + self.data["image"]["source"] + " docker://" + self.registry + self.image_tag,
                    "HEAD " + self.target("image", self.image_tag),
                    *[f"POST /workers/workers name={name}; PUT /workers/scripts/{name}; GET /workers/scripts/{name}/subdomain"
                      for kind, name in self.resources() if kind == "worker"],
                    "GET /workers/durable_objects/namespaces; POST /containers/applications; GET app and instances by ID",
                ],
                "attempt": [
                    "GET /v1/query; POST /v1/query with STOP present; GET /v1/query; GET app instances",
                    "DELETE then GET " + self.target("object", f"{self.names['control']}/{self.stop_key}"),
                    "POST /v1/query once; GET /v1/query for the same ID until terminal or deadline",
                    "GET app instances, usage, and inventory; POST dry read-only observability query",
                    "PUT then GET " + self.target("object", f"{self.names['control']}/{self.stop_key}"),
                ],
                "exact_deletions": ["DELETE " + self.target(kind, name) + ("?force=true" if name == self.names["door"] else "")
                                    for kind, name in self.deletion()],
            },
            "cutoff": {"seconds": CUTOFF, "delete": self.deletion()[:2]},
            "deletion_order": self.deletion(),
        }


def approval(path, plan, now, cleanup=False):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as file:
        info = os.fstat(file.fileno())
        require(info.st_uid == os.getuid() and stat.S_ISREG(info.st_mode) and info.st_mode & 0o077 == 0,
                "approval must be a private regular file owned by this user")
        data = json.load(file)
    require(set(data) == {"owner", "manifest_sha256", "approvals", "limits", "diagnostic",
                          "expires_at", "token_id", "token_permissions", "token_expires_at", "allowances"},
            "unexpected approval fields")
    require(data.get("manifest_sha256") == plan.digest, "approval does not match exact manifest")
    require(set(data.get("approvals", [])) == APPROVALS and bool(data.get("owner")), "approval scopes incomplete")
    require(data.get("limits") == {"expected_usd": 1, "attempts": 1, "cutoff_seconds": CUTOFF}
            and data.get("diagnostic") is plan.data["diagnostic"], "approval limits or diagnostic mismatch")
    if not cleanup:
        require(timestamp(data["expires_at"]) > now, "owner approval expired")
        require(timestamp(data["token_expires_at"]) >= now + MIN_TOKEN_LIFETIME,
                "token must remain valid for two hours after cutoff")
        readings = data["allowances"]
        require(0 <= now - timestamp(readings["checked_at"]) <= 600
                and all(type(readings[k]) is int and readings[k] >= minimum for k, minimum in {
                    "container_seconds": 600, "worker_requests": 1000, "r2_class_a": 100,
                    "r2_class_b": 100, "r2_storage_bytes": 1_000_000,
                }.items()) and readings.get("spending_restriction_checked") is True,
                "recent owner dashboard allowance readings required")
    require(sha(data.get("token_id"), 32) and isinstance(data.get("token_permissions"), list)
            and bool(data["token_permissions"]) and all(sha(group, 32) for group in data["token_permissions"]),
            "approval needs exact token ID and permission group IDs")
    return data


def write_private(path, value):
    path = Path(path)
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=".write-")
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(canonical(value) + b"\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def consume_run(plan):
    # A second --state directory cannot mint a new attempt for the same resource names.
    ledger = Path(pwd.getpwuid(os.getuid()).pw_dir) / "axon/.polly-targets/ballista-operator-kit/consumed"
    ledger.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = os.open(ledger, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(directory)
        require(info.st_uid == os.getuid() and info.st_mode & 0o077 == 0, "consumed-run ledger must be private")
        name = plan.account + "-" + plan.data["run_id"]
        try:
            marker = os.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=directory)
        except FileExistsError:
            raise Refused("run ID already consumed on this operator Mac; use a new manifest and approval") from None
        with os.fdopen(marker, "wb") as file:
            file.write(plan.digest.encode() + b"\n")
            file.flush()
            os.fsync(file.fileno())
        os.fsync(directory)
    finally:
        os.close(directory)


class Journal:
    def __init__(self, directory, plan, create=False):
        self.dir = Path(directory).absolute()
        if create:
            self.dir.mkdir(mode=0o700)
        info = self.dir.lstat()
        require(info.st_uid == os.getuid() and stat.S_ISDIR(info.st_mode) and info.st_mode & 0o077 == 0,
                "run directory must be private and owned by this user")
        self.path = self.dir / "run.json"
        self.plan = plan
        if create:
            write_private(self.path, {"manifest_sha256": plan.digest, "resources": {}, "events": []})
        self.read()

    def read(self):
        data = read_json(self.path)
        require(data["manifest_sha256"] == self.plan.digest, "run record belongs to a different manifest")
        return data

    @contextlib.contextmanager
    def edit(self):
        with os.fdopen(os.open(self.dir / "run.lock", os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = self.read()
            yield data
            write_private(self.path, data)

    def event(self, label, **values):
        with self.edit() as data:
            data["events"].append(label)
            data.update(values)

    def intent(self, kind, name):
        key = kind + ":" + name
        require([kind, name] in self.plan.resources(), "resource outside approved manifest")
        with self.edit() as data:
            require(key not in data["resources"], "resource action already recorded")
            data["resources"][key] = {"kind": kind, "name": name, "state": "intent"}

    def mark(self, kind, name, state, identity=None):
        with self.edit() as data:
            entry = data["resources"][kind + ":" + name]
            if identity is not None:
                entry["identity"] = identity
            entry["state"] = state

    def entry(self, kind, name):
        return self.read()["resources"].get(kind + ":" + name)

    def pending(self):
        return [entry for entry in self.read()["resources"].values() if entry["state"] != "deleted"]
