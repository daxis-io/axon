"""Scripted provider and tool boundaries for the real operator CLI tests."""

import base64
from contextlib import contextmanager
from email import policy
from email.parser import BytesParser
import fcntl
import hashlib
import http.client
import json
from pathlib import Path
import os
import runpy
import signal
import subprocess
import sys
import time
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

import offline_test  # Install the socket audit hook in every Python process.


TOKEN = "synthetic-account-token"
PULL = "synthetic-registry-password"
PUSH = "synthetic-registry-push"
CONFIG = b'{"os":"linux","architecture":"amd64"}'
SCAN_BYTES = {"index.js": b"synthetic scan js", "index_bg.wasm": b"synthetic scan wasm"}
CREATED = "2026-01-01T00:00:00+00:00"


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def sha(value):
    return hashlib.sha256(value).hexdigest()


CONFIG_DIGEST = "sha256:" + sha(CONFIG)
MANIFEST = encode({"config": {"digest": CONFIG_DIGEST}, "layers": []})
IMAGE_DIGEST = "sha256:" + sha(MANIFEST)
USAGE = {"usage": {"vcpus": 0, "memory_mib": 0, "disk_mb": 0, "instances": 0},
         "maximum": {"vcpus": 1, "memory_mib": 8192, "disk_mb": 16000}, "utilization": {}}


@contextmanager
def provider(root):
    with (root / "provider.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        path = root / "provider.json"
        state = json.loads(path.read_bytes())
        yield state
        temporary = path.with_suffix(".tmp")
        temporary.write_bytes(encode(state))
        temporary.replace(path)


def raw(status, value=b"", headers=None):
    return SimpleNamespace(status=status, read=lambda limit: value[:limit],
                           getheaders=lambda: list((headers or {}).items()))


def reply(value=None, *, status=200):
    return raw(status, encode({"success": True, "result": value}))


def present(resource):
    return reply(resource) if resource is not None else raw(404)


def account_api(state, config, method, path, body, headers):
    assert headers["Authorization"] == "Bearer " + TOKEN
    prefix = "/client/v4/accounts/" + config["account"]
    assert path == prefix or path.startswith(prefix + "/")
    route = path[len(prefix):]
    if not route:
        return reply({"id": config["account"]})
    if route == "/tokens/verify":
        return reply({"status": "active", "id": config["token_id"]})
    if route == "/tokens/" + config["token_id"]:
        return reply({"expires_on": config["expires"], "policies": [{"effect": "allow",
                      "resources": {"com.cloudflare.api.account." + config["account"]: "*"},
                      "permission_groups": [{"id": config["permission"]}]}]})
    if route == "/workers/subdomain":
        return reply({"subdomain": "synthetic-account"})
    if route == "/workers/scripts":
        return reply([])
    if route == "/workers/durable_objects/namespaces":
        door = next((name for name in state["workers"] if name.endswith("-door")), None)
        return reply([{"id": "synthetic-door-namespace", "script": door, "class": "Door"}] if door else [])
    if route == "/containers/usage":
        return reply(USAGE)
    if route == "/containers/registries/registry.cloudflare.com/credentials":
        assert method == "POST"
        grants = json.loads(body)["permissions"]
        return reply({"password": PUSH if "push" in grants else PULL})
    if route == "/workers/observability/telemetry/query":
        assert method == "POST" and json.loads(body)["dry"] is True
        if config["mode"] == "telemetry":
            return reply({"events": None})
        if config["mode"] == "empty-telemetry":
            return reply({"events": {"events": []}})
        event = encode({"event": "exit", "role": "supervisor", "reason": "signal", "elapsed_ms": 10}).decode()
        return reply({"events": {"events": [{"source": {"message": event}}]}})
    if route.startswith("/r2/buckets"):
        buckets = state["buckets"]
        if route == "/r2/buckets":
            if method == "GET":
                return reply({"buckets": list(buckets.values())})
            name = json.loads(body)["name"]
            assert method == "POST" and name not in buckets
            buckets[name] = {"name": name, "creation_date": CREATED}
            return reply(buckets[name])
        key = unquote(route.removeprefix("/r2/buckets/"))
        bucket, _, object_key = key.partition("/objects/")
        if object_key:
            assert headers["cf-r2-data-catalog-check"] == "true"
            if method == "GET":
                value = state["objects"].get(key)
                return raw(200, base64.b64decode(value)) if value else raw(404)
            assert bucket in buckets
            if method == "PUT":
                state["objects"][key] = base64.b64encode(body).decode()
            elif method == "DELETE":
                state["objects"].pop(key, None)
            else:
                raise AssertionError(method)
            return raw(204)
        if method == "DELETE":
            assert not any(key.startswith(bucket + "/") for key in state["objects"])
            del buckets[bucket]
            return reply()
        return present(buckets.get(bucket))
    if route.startswith("/workers/scripts/"):
        name = route.removeprefix("/workers/scripts/").split("/")[0]
        if method == "PUT":
            content_type = headers["Content-Type"]
            message = BytesParser(policy=policy.default).parsebytes(
                b"Content-Type: " + content_type.encode() + b"\r\n\r\n" + body)
            parts = {item.get_param("name", header="content-disposition"): item.get_payload(decode=True)
                     for item in message.iter_parts()}
            metadata = json.loads(parts["metadata"])
            if name.endswith("-leaf"):
                assert {item["name"] for item in metadata["bindings"] if item["type"] == "r2_bucket"} == {"TABLES", "OUTPUT"}
                assert "index_bg.wasm" in parts
            if name.endswith("-stop"):
                assert [item["name"] for item in metadata["bindings"] if item["type"] == "r2_bucket"] == ["CONTROL"]
            state["uploads"].append(name)
            return reply({"id": name})
        assert route.endswith("/subdomain") and name in state["uploads"]
        return reply(state["workers"][name]["subdomain"])
    if route.startswith("/workers/workers"):
        workers = state["workers"]
        if route == "/workers/workers":
            if method == "GET":
                return reply(list(workers.values()))
            assert method == "POST"
            value = json.loads(body)
            name = value["name"]
            assert name not in workers and not any(value["subdomain"].values())
            workers[name] = {"id": name + "-id", **value}
            return reply(workers[name])
        identity = route.removeprefix("/workers/workers/")
        found = next((value for value in workers.values() if value["id"] == identity), None)
        if method == "DELETE" and found:
            assert not found["name"].endswith("-door") or state["app"] is None
            del workers[found["name"]]
        return present(found)
    if route == "/containers/applications":
        if method == "GET":
            return reply([state["app"]] if state["app"] else [])
        assert method == "POST" and state["app"] is None
        state["app"] = {"id": "synthetic-app-id", **json.loads(body)}
        return reply(state["app"])
    if route == "/containers/applications/synthetic-app-id":
        if method == "DELETE":
            state["app"] = None
            state["instance_stopping"] = config["mode"] == "normal"
            return reply()
        if state["app"]:
            state["app_reads"] += 1
            if state["app_reads"] == 2:
                return raw(404)  # The first ready() read, after ownership was confirmed.
        return present(state["app"])
    if route == "/containers/applications/synthetic-app-id/instances-v2":
        if state["app"] is not None:
            return reply([{"id": "synthetic-instance", "status": {"state": "stopped"},
                           "location": {"region": "fixture"}}] if state["answer"] else [])
        if state.pop("instance_stopping", False):
            return reply([{"id": "synthetic-instance", "status": {"state": "stopping"}}])
        return raw(404)
    raise AssertionError((method, path))


def registry_api(state, method, path, headers):
    auth = headers["Authorization"]
    assert auth in {"Basic " + base64.b64encode(("v1:" + secret).encode()).decode() for secret in (PULL, PUSH)}
    if path == "/v2/_catalog":
        catalog = {}
        for name in state["images"]:
            image, tag = name.split(":")
            catalog.setdefault(image, []).append(tag)
        return raw(200, encode({"repositories": catalog}))
    repo, tag = path.removeprefix("/v2/").split("/manifests/")
    key = repo + ":" + tag
    if key not in state["images"]:
        return raw(404)
    if method == "DELETE":
        state["images"].remove(key)
        return raw(204)
    assert method == "HEAD"
    return raw(200, headers={"Docker-Content-Digest": IMAGE_DIGEST})


def bridge_api(state, config, method, path, headers):
    assert path == "/v1/query" and headers.get("x-axon-door-secret")
    identity = headers["x-axon-execution-id"]
    if method == "GET":
        return raw(200, encode(state["answer"])) if state["answer"] else raw(404, b'{"error":"no_claim"}')
    assert method == "POST"
    if any(key.endswith("/qualification/_ops/stop.json") for key in state["objects"]):
        return raw(503, b'{"error":"stopped"}')
    assert state["posts"] == 0 and state["app"] is not None
    state["posts"] += 1
    now = int(time.time() * 1000)
    state["answer"] = {
        "id": identity, "claimedAt": now, "startAt": now, "queryAt": now, "savedAt": now,
        "answer": {"ok": True, "output": config["expected"]},
        "scans": [{"partition": part, "receipt": {"ok": True, "status": 200, "r2Gets": 3,
                   "leafMs": 15, "handlerMs": 20}} for part in (0, 1)],
        "shutdown": {"by": "door", "asked": True, "finishedAt": now}, "exit": {"code": 0, "forced": False},
    }
    return raw(200, encode(state["answer"]))


class Connection:
    def __init__(self, root, host):
        self.root, self.host = root, host

    def request(self, method, path, body=None, headers=None):
        config = json.loads((self.root / "fixture.json").read_bytes())
        path = urlsplit(path).path
        paused = interrupted = False
        with provider(self.root) as state:
            state["calls"].append([self.host, method, path])
            if self.host == "api.cloudflare.com":
                if method == "GET" and path.endswith("/instances-v2") and state["answer"] and state["app"]:
                    if not state.get("after_answer"):
                        state["after_answer"] = True
                        state["door_already_saved"] = (self.root / "state/door-record.json").exists()
                        paused = config["mode"] == "kill"
                self.response = account_api(state, config, method, path, body, headers)
            elif self.host == "registry.cloudflare.com":
                self.response = registry_api(state, method, path, headers)
            else:
                assert self.host == "127.0.0.1"
                self.response = bridge_api(state, config, method, path, headers)
                interrupted = config["mode"] == "interrupt" and method == "POST" and self.response.status == 200
        if interrupted:
            os.kill(os.getpid(), signal.SIGINT)
        if paused:
            (self.root / "paused-after-query").touch()
            time.sleep(30)
            raise AssertionError("test did not kill the main process")

    def getresponse(self):
        return self.response

    def close(self):
        pass


def run_tool(root, tool, args):
    if tool == "node" and args[-1] == "--version":
        print("4.177.0" if len(args) > 1 else "v22.19.0")
    elif tool in {"node", "caffeinate"}:
        marker = root / ("bridge-alive" if tool == "node" else "power-alive")
        def done(*_):
            marker.unlink(missing_ok=True)
            raise SystemExit(0)
        signal.signal(signal.SIGTERM, done)
        marker.write_text(str(os.getpid()))
        time.sleep(40)
        done()
    elif tool == "esbuild":
        output, = (arg.split("=", 1)[1] for arg in args if arg.startswith("--outfile="))
        Path(output).write_bytes(Path(args[0]).read_bytes())
    elif tool == "skopeo" and args[0] == "inspect":
        assert "--no-creds" in args and args[-1].endswith("@" + IMAGE_DIGEST)
        sys.stdout.buffer.write(CONFIG if "--config" in args else MANIFEST)
    elif tool == "skopeo":
        assert args[0] == "copy" and "--src-no-creds" in args and "--preserve-digests" in args
        fd = int(args[args.index("--dest-authfile") + 1].rsplit("/", 1)[1])
        with os.fdopen(fd, "rb") as incoming:
            auth = json.load(incoming)["auths"]["registry.cloudflare.com"]["auth"]
        assert base64.b64decode(auth) == ("v1:" + PUSH).encode()
        key = args[-1].removeprefix("docker://registry.cloudflare.com/")
        with provider(root) as state:
            state["images"].append(key)
    else:
        raise AssertionError(tool)


def run_kit(root, command, args):
    kit_dir = root / "repo/qualification/ballista-operator-kit"
    sys.path.insert(0, str(kit_dir))
    import model
    model.SCAN = {name: sha(value) for name, value in SCAN_BYTES.items()}
    model.IMAGE_CONFIG = CONFIG_DIGEST
    model.pwd = SimpleNamespace(getpwuid=lambda _: SimpleNamespace(pw_dir=str(root)))
    if command == "stage":
        script = kit_dir / "stage.py"
        sys.argv = [str(script), *args]
    else:
        script = kit_dir / "kit.py"
        sys.argv = [str(script), command, *args]
    original_popen = subprocess.Popen
    def popen(argv, *positional, **options):
        if argv[0] == "/usr/bin/caffeinate":
            argv = [str(root / "caffeinate")]
        elif "_cutoff" in argv:
            # Never let an unmatched watchdog launch escape the fixture, even on a failed test.
            if (len(argv) < 4 or argv[0] != sys.executable or argv[1] != "-B"
                    or Path(argv[2]).resolve() != script.resolve() or argv[3] != "_cutoff"):
                raise AssertionError("unexpected fixture watchdog command")
            argv = [sys.executable, "-B", str(Path(__file__).resolve()), str(root), "_cutoff", *argv[4:]]
        return original_popen(argv, *positional, **options)
    subprocess.Popen = popen
    isfile = os.path.isfile
    os.path.isfile = lambda path: str(path) == "/usr/bin/caffeinate" or isfile(path)
    http.client.HTTPConnection = http.client.HTTPSConnection = lambda host, *_, **__: Connection(root, host)
    runpy.run_path(str(script), run_name="__main__")


if __name__ == "__main__":
    if sys.argv[1] == "tool":
        run_tool(Path(sys.argv[2]), sys.argv[3], sys.argv[4:])
    else:
        run_kit(Path(sys.argv[1]), sys.argv[2], sys.argv[3:])
