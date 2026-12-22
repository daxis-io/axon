"""Cloudflare and registry adapters. Constructed only after local approval."""

import base64
from contextlib import contextmanager
from http import client as http_client
import json
import os
import re
import secrets
import ssl
import sys
import time
import subprocess
import tomllib
from pathlib import Path
from urllib.parse import parse_qsl, quote, urlencode, urlsplit

from model import (
    HERE, WORKERS, LOCKDOWN_ENV, MIN_TOKEN_LIFETIME, NODE, WRANGLER, CredentialRejected, IdentityMismatch, Refused, canonical, digest,
    require, timestamp, write_private,
)


# Wrangler 4.177.0 instanceTypes["standard-1"], consumed by inferInstanceType.
STANDARD_1 = {"vcpus": 0.5, "memory_mib": 4096, "disk_mb": 8000}


class HTTPFailure(Refused):
    def __init__(self, method, path, status):
        self.status = status
        super().__init__(f"{method} {path} returned HTTP {status}")


def http(host, method, path, body=None, headers=None, *, port=None, absent=False, return_status=False, timeout=None):
    # No redirects, implicit proxy discovery, credential discovery or retries.
    if port:
        connection = http_client.HTTPConnection(host, port, timeout=timeout or 8)
    else:
        # The python.org Mac installation can lack its own CA bundle.
        ca = "/etc/ssl/cert.pem" if sys.platform == "darwin" else None
        connection = http_client.HTTPSConnection(host, timeout=timeout or 12,
                                                 context=ssl.create_default_context(cafile=ca))
    try:
        connection.request(method, path, body=body, headers=headers or {})
        reply = connection.getresponse()
        raw = reply.read(2_097_153)
        require(len(raw) <= 2_097_152, "remote response exceeded collection bound")
        if return_status:
            return reply.status, raw
        if reply.status == 404 and absent:
            return None, {}
        if host == "api.cloudflare.com" and reply.status in (401, 403):
            raise CredentialRejected(f"Cloudflare rejected the account token (HTTP {reply.status})")
        if not 200 <= reply.status < 300:
            raise HTTPFailure(method, path, reply.status)
        return raw, {key.lower(): value for key, value in reply.getheaders()}
    except (OSError, http_client.HTTPException):
        raise Refused(f"{method} {path} connection failed") from None
    finally:
        connection.close()


@contextmanager
def authfile(host, username, password):
    auth = base64.b64encode((username + ":" + password).encode()).decode()
    body = canonical({"auths": {host: {"auth": auth}}})
    require(len(body) <= 4096, "registry credential exceeds pipe bound")
    incoming, outgoing = os.pipe()
    try:
        with os.fdopen(outgoing, "wb") as pipe:
            pipe.write(body)
        yield incoming, f"/dev/fd/{incoming}"
    finally:
        os.close(incoming)


def part_form(metadata, modules):
    boundary = "axon-" + secrets.token_hex(20)
    chunks = []

    def part(name, data, content, filename=""):
        disposition = f'Content-Disposition: form-data; name="{name}"'
        if filename:
            disposition += f'; filename="{filename}"'
        chunks.extend([f"--{boundary}\r\n{disposition}\r\nContent-Type: {content}\r\n\r\n".encode(), data, b"\r\n"])

    part("metadata", canonical(metadata), "application/json")
    for name, data in modules.items():
        part(name, data, "application/wasm" if name.endswith(".wasm") else "application/javascript+module", name)
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), {"Content-Type": f"multipart/form-data; boundary={boundary}"}


def configs(plan):
    rendered = {}
    keys = {"<operator-image-by-digest>": plan.image_ref}
    keys.update({f"<operator-{k}-name>": plan.names[k] for k in ("stop", "leaf", "door")})
    keys.update({f"<operator-{k}-bucket>": plan.names[k] for k in ("control", "tables", "output")})
    for lane in ("stop", "leaf", "door"):
        raw = (WORKERS / f"wrangler.{lane}.toml").read_text()
        for placeholder, value in keys.items():
            raw = raw.replace(placeholder, value)
        require("<operator-" not in raw, "unrendered Worker placeholder")
        config = tomllib.loads(raw)
        require(config["workers_dev"] is False and config["preview_urls"] is False and not config.get("routes"),
                "Worker would expose a public route")
        config["main"] = f"{lane}.js"
        config["observability"] = {"enabled": True}
        if lane == "door":
            config["vars"]["OBSERVE_BALLISTA_PORTS"] = "1" if plan.data["diagnostic"] else "0"
            config["containers"][0]["name"] = plan.names["app"]
        rendered[lane] = config
    return rendered


def worker_metadata(config, private_values):
    bindings = [{"name": k, "type": "plain_text", "text": v} for k, v in config["vars"].items()]
    bindings.extend({"name": k, "type": "secret_text", "text": v} for k, v in private_values.items())
    bindings.extend(
        {"name": row["binding"], "type": "r2_bucket", "bucket_name": row["bucket_name"]}
        for row in config.get("r2_buckets", [])
    )
    bindings.extend(
        {"name": row["binding"], "type": "service", **{k: v for k, v in row.items() if k != "binding"}}
        for row in config.get("services", [])
    )
    metadata = {"main_module": config["main"], "compatibility_date": config["compatibility_date"],
                "observability": config["observability"], "bindings": bindings, "keep_bindings": []}
    if "containers" in config:
        bindings.append({"name": "DOOR", "type": "durable_object_namespace", "class_name": "Door"})
        metadata["migrations"] = {"new_tag": "v1", "steps": [{"new_sqlite_classes": ["Door"]}]}
        metadata["containers"] = [{"class_name": "Door"}]
    return metadata


class Cloud:
    def __init__(self, plan, credentials, work):
        self.plan = plan
        self.api_token = credentials["api_token"]
        self.pull = credentials["registry_pull"]
        self.pull_refresh_at = None
        self.ghcr_user = credentials.get("ghcr_user")
        self.ghcr_pull = credentials.get("ghcr_pull")
        self.work = Path(work)
        self.account = "/accounts/" + plan.account
        self.bridge_process = None
        self.bridge_lifetime = None
        self.bridge_port = 18787
        self.rendered = configs(plan)
        self.env = {
            **LOCKDOWN_ENV,
            "HOME": str(self.work),
            "XDG_CONFIG_HOME": str(self.work / "config"),
            "XDG_CACHE_HOME": str(self.work / "cache"),
            "DOCKER_CONFIG": str(self.work / "docker"),
            "TMPDIR": str(self.work),
            "WRANGLER_SEND_METRICS": "false",
            "WRANGLER_HIDE_BANNER": "true",
            "WRANGLER_LOG_PATH": "/dev/null",
        }

    def api(self, method, path, value=None, *, body=None, headers=None, absent=False, envelope=False):
        hdr = {"Authorization": "Bearer " + self.api_token, **(headers or {})}
        if value is not None:
            body, hdr["Content-Type"] = canonical(value), "application/json"
        raw, _ = http("api.cloudflare.com", method, "/client/v4" + self.account + path,
                      body, hdr, absent=absent)
        if raw is None:
            return None
        if not raw:
            return True
        try:
            reply = json.loads(raw)
        except ValueError:
            raise Refused(f"Cloudflare {method} {path} response was not JSON") from None
        require(reply.get("success") is True, f"Cloudflare rejected {method} {path}")
        return reply if envelope else reply.get("result")

    def registry(self, method, path, password=None, absent=False):
        def request(secret):
            credential = base64.b64encode(("v1:" + secret).encode()).decode()
            return http("registry.cloudflare.com", method, "/v2/" + path, headers={
                "Authorization": "Basic " + credential,
                "Accept": "application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json",
            }, absent=absent)
        if password is not None:
            return request(password)
        if self.pull_refresh_at is not None and time.monotonic() >= self.pull_refresh_at:
            self.refresh_registry()
        try:
            return request(self.pull)
        except HTTPFailure as error:
            if self.pull_refresh_at is None or error.status not in (401, 403):
                raise
            self.refresh_registry()
            return request(self.pull)

    def obj(self, method, name, data=None, absent=False):
        bucket, key = name.split("/", 1)
        return http("api.cloudflare.com", method,
                    "/client/v4" + self.account + f"/r2/buckets/{bucket}/objects/" + quote(key, safe="/"),
                    body=data, headers={"Authorization": "Bearer " + self.api_token,
                                        "cf-r2-data-catalog-check": "true"}, absent=absent)

    def usage(self):
        return self.api("GET", "/containers/usage")

    def paging(self, path, key=None):
        results = []
        for page in range(1, 101):
            envelope = self.api("GET", f"{path}?per_page=100&page={page}", envelope=True)
            value = envelope["result"]
            entries = value[key] if key else value
            require(isinstance(entries, list), "inventory response shape changed")
            results.extend(entries)
            info = envelope.get("result_info") or {}
            if "total_count" in info:
                if len(results) >= info["total_count"]:
                    return results
                require(bool(entries), "inventory ended before reported total")
            elif len(entries) < 100:
                return results
        raise Refused("inventory pagination exceeded its bound")

    def cursor_pages(self, path, token_name, response_key, items_key=None):
        rows, seen = [], set()
        query = "?per_page=100"
        for _ in range(100):
            page = self.api("GET", path + query, envelope=True)
            result = page["result"]
            entries = result[items_key] if items_key else result
            require(isinstance(entries, list), "inventory response shape changed")
            rows.extend(entries)
            info = page.get("result_info") or {}
            token = info.get(response_key)
            if not token:
                require(info.get("total_count", len(rows)) <= len(rows), "inventory cursor missing")
                return rows
            require(isinstance(token, str) and token not in seen, "inventory cursor repeated or malformed")
            seen.add(token)
            query = "?per_page=100&" + token_name + "=" + quote(token, safe="")
        raise Refused("inventory pagination exceeded its bound")

    def apps(self, name=None):
        path = "/containers/applications"
        rows = self.cursor_pages(path, "page_token", "next_page_token")
        return rows if name is None else [row for row in rows if row["name"] == name]

    def workers(self):
        # The beta Worker resource has an immutable Worker ID, unlike the script-name API.
        return self.paging("/workers/workers")

    def registry_catalog(self):
        path = "_catalog?tags=true"
        catalog, seen = {}, set()
        for _ in range(100):
            raw, headers = self.registry("GET", path)
            for name, tags in json.loads(raw)["repositories"].items():
                catalog.setdefault(name, set()).update(tags)
            # Wrangler 4.177.0 nextCatalogQuery reanchors pagination to the catalog endpoint.
            links = []
            for enclosed, bare, parameters in re.findall(r'(?:^|,)\s*(?:<([^>]+)>|([^;,\s]+))((?:;[^,]*)?)',
                                                          headers.get("link", "")):
                relation = re.search(r';\s*rel\s*=\s*(?:"([^"]+)"|([^;\s]+))', parameters, re.I)
                if relation and "next" in (relation[1] or relation[2]).lower().split():
                    links.append(enclosed or bare)
            if not links:
                return catalog
            require(len(links) == 1, "registry catalog has ambiguous next links")
            query = {key: value for key, value in parse_qsl(urlsplit(links[0]).query)
                     if key in {"last", "page_token", "n"}}
            require(query.get("last") or query.get("page_token"), "registry catalog has no next cursor")
            query["tags"] = "true"
            path = "_catalog?" + urlencode(sorted(query.items()))
            require(path not in seen, "registry catalog pagination repeated a cursor")
            seen.add(path)
        raise Refused("registry catalog pagination exceeded its bound")

    def inventory(self):
        workers = self.workers()
        apps = self.apps()
        buckets = self.cursor_pages("/r2/buckets", "cursor", "cursor", "buckets")
        catalog = self.registry_catalog()
        return {
            "worker": {row["name"]: row["id"] for row in workers},
            "app": {row["name"]: row["id"] for row in apps},
            "bucket": {row["name"]: row["creation_date"] for row in buckets},
            "image": {f"{name.strip('/').removeprefix(self.plan.account + '/')}:{tag}": True
                      for name, tags in catalog.items() for tag in tags},
        }

    def verify_token(self, owner, now, cleanup=False):
        # This kit uses an account-owned API token, not an OAuth login or global API key.
        token = self.api("GET", "/tokens/verify")
        require(token["status"] == "active" and (cleanup or token["id"] == owner["token_id"]),
                "token identity or state mismatch")
        policy = self.api("GET", "/tokens/" + quote(token["id"], safe=""))
        expiry = timestamp(policy["expires_on"])
        require(expiry > now, "token policy has expired")
        if not cleanup:
            require(expiry >= max(now + MIN_TOKEN_LIFETIME, timestamp(owner["token_expires_at"])),
                    "token policy must remain valid for two hours after cutoff")
        grants = set()
        for entry in policy["policies"]:
            require(entry["effect"] == "allow"
                    and set(entry["resources"]) == {"com.cloudflare.api.account." + self.plan.account},
                    "token policy scope differs from approved account")
            grants.update(group["id"] for group in entry["permission_groups"])
        require(grants == set(owner["token_permissions"]), "token permission IDs differ from approval")
        return token["id"], sorted(grants)

    def preflight(self, owner, now):
        account = self.api("GET", "")
        require(account["id"] == self.plan.account, "account identity mismatch")
        token, grants = self.verify_token(owner, now)
        subdomain = self.api("GET", "/workers/subdomain")
        require(bool(subdomain.get("subdomain")), "existing workers.dev subdomain needed for preview transport")
        self.api("GET", "/workers/scripts")
        self.paging("/workers/durable_objects/namespaces")
        usage = self.usage()
        for key, need in STANDARD_1.items():
            require(usage["maximum"][key] - usage["usage"][key] >= need, f"insufficient live Container {key}")
        return {"account": self.plan.account, "token_id": token, "usage": usage,
                "permission_ids": grants, "subdomain_present": True}

    def configure(self, inputs, node, wrangler, skopeo):
        self.node = str(Path(node).resolve())
        self.wrangler = str(Path(wrangler).resolve())
        self.skopeo = str(Path(skopeo).resolve())
        require(digest(Path(self.wrangler).read_bytes()) == self.plan.data["wrangler"]["cli_sha256"],
                "Wrangler CLI byte pin mismatch")
        self.env["PATH"] = str(Path(self.node).parent) + ":" + LOCKDOWN_ENV["PATH"]
        require(self.command([self.node, "--version"]).strip() == ("v" + NODE).encode(), "Node version mismatch")
        require(WRANGLER.encode() in self.command([self.node, self.wrangler, "--version"]).split(),
                "Wrangler version mismatch")
        require(os.access(self.skopeo, os.X_OK), "skopeo executable required")
        for name, config in self.rendered.items():
            write_private(self.work / f"rendered-{name}.json", config)
        self.modules = inputs

    def command(self, argv, **options):
        try:
            result = subprocess.run(argv, env=self.env, cwd=self.work, timeout=180, capture_output=True,
                                    check=False, **options)
        except (OSError, subprocess.TimeoutExpired):
            raise Refused(f"{Path(argv[0]).name} failed to complete") from None
        require(result.returncode == 0, f"{Path(argv[0]).name} failed; child output withheld")
        return result.stdout

    def mint_registry(self, permissions=("push", "pull")):
        result = self.api("POST", "/containers/registries/registry.cloudflare.com/credentials",
                          {"expiration_minutes": 15, "permissions": list(permissions)})
        require(isinstance(result.get("password"), str) and bool(result["password"]), "registry credential unavailable")
        return result["password"]

    def refresh_registry(self):
        expires = time.monotonic() + 14 * 60
        self.pull = self.mint_registry(("pull",))
        self.pull_refresh_at = expires

    @contextmanager
    def ghcr_args(self, *, copy=False):
        prefix = "--src-" if copy else "--"
        if self.ghcr_user and self.ghcr_pull:
            with authfile("ghcr.io", self.ghcr_user, self.ghcr_pull) as (fd, path):
                yield [prefix + "authfile", path], (fd,)
        else:
            yield [prefix + "no-creds"], ()

    def image_source(self):
        source = "docker://" + self.plan.data["image"]["source"]
        def inspect(*flags):
            with self.ghcr_args() as (auth, fds):
                return self.command([self.skopeo, "inspect", *flags, *auth, source], pass_fds=fds)
        raw = inspect("--raw")
        require("sha256:" + digest(raw) == self.plan.data["image"]["digest"], "source image digest mismatch")
        manifest = json.loads(raw)
        require("config" in manifest and "layers" in manifest and "manifests" not in manifest,
                "image must be a single linux/amd64 manifest")
        pin = self.plan.data["image"]["config_digest"]
        require(manifest["config"].get("digest") == pin, "source image config descriptor differs from reviewed #349 build")
        raw_config = inspect("--raw", "--config")
        require("sha256:" + digest(raw_config) == pin, "source image config bytes differ from reviewed #349 build")
        cfg = json.loads(raw_config)
        require(cfg["os"] == "linux" and cfg["architecture"] == "amd64", "source image platform mismatch")

    def create(self, kind, name, value=None):
        if kind == "bucket":
            result = self.api("POST", "/r2/buckets", {"name": name})
            require(result["name"] == name and timestamp(result["creation_date"]) > 0, "bucket creation identity missing")
            return result["creation_date"]
        if kind == "object":
            self.obj("PUT", name, value)
            return digest(value)
        if kind == "image":
            password = self.mint_registry()
            with self.ghcr_args(copy=True) as (auth, fds), \
                 authfile("registry.cloudflare.com", "v1", password) as (dest_fd, dest_path):
                self.command([self.skopeo, "copy", "--preserve-digests", *auth,
                              "--dest-authfile", dest_path, "docker://" + self.plan.data["image"]["source"],
                              "docker://" + self.plan.registry + name], pass_fds=(*fds, dest_fd))
            self.pull_refresh_at = 0
            return self.plan.data["image"]["digest"]
        if kind == "worker":
            identity = self.api("POST", "/workers/workers", {"name": name, "subdomain": {
                "enabled": False, "previews_enabled": False,
            }})
            require(identity["name"] == name and identity["id"], "Worker creation identity missing")
            return identity["id"]
        if kind == "app":
            result = self.api("POST", "/containers/applications", value)
            require(result["name"] == name and result["id"], "Container creation identity missing")
            return result["id"]
        raise Refused("unsupported resource kind")

    def upload_worker(self, role, private_values, expected_id):
        config = self.rendered[role]
        name = config["name"]
        require(self.owned_identity("worker", name, expected_id) == expected_id, "Worker changed before upload")
        existing = self.api("GET", "/workers/workers/" + quote(expected_id, safe=""))
        require(existing["id"] == expected_id and existing["subdomain"]["enabled"] is False
                and existing["subdomain"]["previews_enabled"] is False, "empty Worker privacy not confirmed")
        modules = {config["main"]: self.modules["workers/" + config["main"]]}
        if role == "leaf":
            modules["index_bg.wasm"] = self.modules["scan/index_bg.wasm"]
        body, headers = part_form(worker_metadata(config, private_values), modules)
        result = self.api("PUT", "/workers/scripts/" + name, body=body, headers=headers)
        require(result["id"] == name and self.owned_identity("worker", name, expected_id) == expected_id,
                "Worker identity changed during upload")
        self.private_worker(name)

    def private_worker(self, name):
        value = self.api("GET", f"/workers/scripts/{name}/subdomain")
        require(value["enabled"] is False and value["previews_enabled"] is False,
                f"Worker {name} has an enabled URL")

    def application_body(self):
        name = self.plan.names["door"]
        namespaces = self.paging("/workers/durable_objects/namespaces")
        values = [item["id"] for item in namespaces if item.get("script") == name and item.get("class") == "Door"
                  and not item.get("preview") and not item.get("dispatch_namespace")]
        require(len(values) == 1, "exact door namespace is unavailable")
        return {"name": self.plan.names["app"], "scheduling_policy": "default",
                "configuration": {"image": self.plan.image_ref, "instance_type": "standard-1"},
                "observability": {"logs": {"enabled": True}},
                "durable_objects": {"namespace_id": values[0]}, "instances": 0, "max_instances": 1}

    def ready(self, app_id, expected):
        path = "/containers/applications/" + quote(app_id, safe="")
        deadline = time.monotonic() + 45
        result = self.api("GET", path, absent=True)
        while result is None and time.monotonic() < deadline:
            time.sleep(1)
            result = self.api("GET", path, absent=True)
        require(result is not None, "Container app did not become readable")
        configuration = result["configuration"]
        # Wrangler 4.177.0 cleanApplicationFromAPI/inferInstanceType uses this expanded tuple.
        named = configuration.get("instance_type")
        expanded = (configuration.get("vcpu"), configuration.get("memory_mib"),
                    (configuration.get("disk") or {}).get("size_mb"))
        standard = tuple(STANDARD_1[key] for key in ("vcpus", "memory_mib", "disk_mb"))
        correct_size = (named is None and expanded == standard) or (
            named == "standard-1" and all(given is None or given == expected_value
                                         for given, expected_value in zip(expanded, standard)))
        require(result["id"] == app_id and result["name"] == expected["name"]
                and result["durable_objects"] == expected["durable_objects"]
                and result["max_instances"] == 1 and result["scheduling_policy"] == "default"
                and configuration["image"] == self.plan.image_ref
                and correct_size, "Container app configuration mismatch")
        require(result["observability"]["logs"]["enabled"] is True, "Container application logs are disabled")
        return result

    def identity(self, kind, name):
        if kind == "object":
            raw, _ = self.obj("GET", name, absent=True)
            return None if raw is None else digest(raw)
        if kind == "bucket":
            row = self.api("GET", "/r2/buckets/" + name, absent=True)
            if row is None:
                return None
            if row.get("name") != name or not row.get("creation_date"):
                raise IdentityMismatch("bucket identity unavailable")
            return row["creation_date"]
        if kind == "image":
            image, tag = name.split(":")
            raw, headers = self.registry("HEAD", f"{self.plan.account}/{image}/manifests/{tag}", absent=True)
            if raw is not None:
                require("docker-content-digest" in headers, "registry omitted tag digest")
                return headers["docker-content-digest"]
            return None
        if kind in {"app", "worker"}:
            rows = self.workers() if kind == "worker" else self.apps(name)
            matches = [row["id"] for row in rows if row["name"] == name]
            if len(matches) > 1 or any(not item for item in matches):
                raise IdentityMismatch("resource name has ambiguous identity")
            return matches[0] if matches else None
        raise Refused("unsupported identity")

    def owned_identity(self, kind, name, identity):
        prefix = "/workers/workers/" if kind == "worker" else "/containers/applications/"
        row = self.api("GET", prefix + quote(identity, safe=""), absent=True)
        if row is None:
            return None
        if row["id"] != identity or row["name"] != name:
            raise IdentityMismatch("resource ID points to a different name or identity")
        return identity

    def delete(self, kind, name, identity):
        if kind == "object":
            self.obj("DELETE", name, absent=True)
        elif kind == "bucket":
            self.api("DELETE", "/r2/buckets/" + name, absent=True)
        elif kind == "image":
            password = self.mint_registry()
            image, tag = name.split(":")
            path = f"{self.plan.account}/{image}/manifests/{tag}"
            _, headers = self.registry("HEAD", path, password)
            if headers.get("docker-content-digest") != identity:
                raise IdentityMismatch("tag changed since creation")
            # The pinned CLI's following account-wide GC is intentionally unnecessary here.
            self.registry("DELETE", path, password, absent=True)
        elif kind in {"worker", "app"}:
            prefix = "/workers/workers/" if kind == "worker" else "/containers/applications/"
            target = prefix + quote(identity, safe="")
            if self.owned_identity(kind, name, identity) is not None:
                # An authenticated Wrangler preview can still reference the exact door at cutoff.
                force = "?force=true" if kind == "worker" and name == self.plan.names["door"] else ""
                self.api("DELETE", target + force, absent=True)
        else:
            raise Refused("unsupported deletion")

    def instances(self, app):
        response = self.api("GET", f"/containers/applications/{quote(app, safe='')}/instances-v2",
                            absent=True, envelope=True)
        if response is None:
            return None
        require(not (response.get("result_info") or {}).get("next_page_token"),
                "unexpected instance list pagination")
        return response["result"]

    def process_events(self, start, end):
        value = self.api("POST", "/workers/observability/telemetry/query", {
            "queryId": "axon-ballista-" + self.plan.data["run_id"], "dry": True, "view": "events",
            "limit": 100, "timeframe": {"from": int(start * 1000), "to": int(end * 1000) + 1},
            "parameters": {"filters": [{"key": "$metadata.service", "operation": "=",
                                        "type": "string", "value": self.plan.names["door"]}]},
        })
        envelope = value.get("events") if isinstance(value, dict) else None
        rows = envelope.get("events") if isinstance(envelope, dict) else None
        require(isinstance(rows, list) and all(isinstance(item, dict) for item in rows),
                "telemetry reply missing event rows")
        # Retain only fixed supervisor events, never whole invocation log bodies.
        events = []
        for item in rows:
            source = item.get("source")
            message = source.get("message") if isinstance(source, dict) else source
            if not isinstance(message, str) or len(message) > 512:
                continue
            try:
                row = json.loads(message)
            except ValueError:
                continue
            if (isinstance(row, dict) and set(row) == {"event", "role", "reason", "elapsed_ms"}
                    and all(isinstance(row[k], str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,50}", row[k])
                            for k in ("event", "role", "reason")) and type(row["elapsed_ms"]) is int):
                events.append(row)
        return events

    def start_bridge(self):
        require(self.bridge_process is None, "bridge already started")
        # A local listener and the pinned CLI's authenticated preview transport.
        bridge = {
            "name": self.plan.names["bridge"], "main": str(HERE / "bridge.mjs"),
            "compatibility_date": "2026-11-08", "account_id": self.plan.account,
            "workers_dev": False, "preview_urls": False,
            "services": [{"binding": "DOOR", "service": self.plan.names["door"], "remote": True}],
            "dev": {"ip": "127.0.0.1", "port": self.bridge_port, "enable_containers": False},
        }
        path = self.work / "bridge.json"
        write_private(path, bridge)
        incoming, outgoing = os.pipe()
        try:
            self.bridge_process = subprocess.Popen(
                [sys.executable, "-B", str(HERE / "bridge_guard.py"), str(incoming), self.node,
                 self.wrangler, "dev", "--ip", "127.0.0.1", "--port", str(self.bridge_port),
                 "--inspector-port", "0", "--config", str(path)],
                env={**self.env, "CLOUDFLARE_API_TOKEN": self.api_token}, cwd=self.work,
                pass_fds=(incoming,), start_new_session=True, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            self.bridge_lifetime = outgoing
        except Exception:
            os.close(outgoing)
            raise
        finally:
            os.close(incoming)

    def bridge(self, method, execution_id, secret):
        require(self.bridge_process is not None and self.bridge_process.poll() is None, "bridge process exited")
        # One actual call. In particular the POST is never retried here or on redirects.
        status, raw = http("127.0.0.1", method, "/v1/query", headers={
            "x-axon-execution-id": execution_id, "x-axon-door-secret": secret,
        }, port=self.bridge_port, return_status=True, timeout=115 if method == "POST" else 8)
        try:
            return status, json.loads(raw)
        except ValueError:
            raise Refused("bridge response was not JSON") from None

    def close_bridge(self):
        if self.bridge_lifetime is not None:
            os.close(self.bridge_lifetime)
            self.bridge_lifetime = None
        if self.bridge_process is not None:
            try:
                self.bridge_process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                raise Refused("local bridge did not exit after its parent pipe closed") from None
        self.bridge_process = None
