"""Post-create readers for the disposable unsigned COUNT Workflow probe."""

from contextlib import closing
import http.client
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time

from operator_evidence import (
    ProbeReadScope,
    VERSION_ROLES,
    _active_version,
    _check_echoes,
    _decode_json,
    _owned_echo_expectations,
    _response_result,
    _valid_read_observation,
    output_version_subchecks_match,
    record_active_version_rechecks,
    record_full_step_output,
    record_instance_preview,
)


_WORKFLOW_CLASS = "PrivateCountProbe"
_TERMINAL = ("complete", "errored", "terminated")
_PENDING = ("queued", "running", "paused", "waitingForPause", "waiting", "rollingBack")
_MAX_BODY = 1024 * 1024
_READ_SECONDS = 10
_WORKERS = VERSION_ROLES[1:]


class ReadFailure(Exception):
    """A diagnostic safe to store without the provider response or credentials."""

    def __init__(self, status):
        super().__init__(status)
        self.status = status


def _identifier(value):
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", value) is not None


def _json_bytes(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def _save(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
        temporary = Path(output.name)
        try:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def _get(account_id, bearer, target, timeout):
    # http.client uses a direct TLS connection and has no redirect or retry handler.
    with closing(_connection(timeout)) as connection:
        connection.request("GET", f"/client/v4/accounts/{account_id}{target}", headers={
            "Accept": "application/json",
            "Authorization": f"Bearer {bearer}",
        })
        with connection.getresponse() as response:
            if response.status in (401, 403):
                raise ReadFailure("authorization_denied")
            if response.status != 200 or response.headers.get_content_type() != "application/json":
                raise ReadFailure("read_failed")
            raw = response.read(_MAX_BODY + 1)
            if len(raw) > _MAX_BODY or response.length not in (None, 0):
                raise ReadFailure("invalid_response")
            return raw


def _connection(timeout):
    return http.client.HTTPSConnection("api.cloudflare.com", timeout=timeout)


def _active_read(get, role, scope, workers, directory):
    if role == "workflow":
        caller = workers["caller"]["name"]
        target = f"/workflows/{scope.workflow_name}"
        detail = _response_result(get(target))
        active = _active_version(role, detail, scope.workflow_id)
        if (detail.get("name"), detail.get("script_name"), detail.get("class_name")) != (
            scope.workflow_name, caller, _WORKFLOW_CLASS
        ) or not _identifier(active):
            raise ValueError("Workflow ownership mismatch")
        version_target = f"{target}/versions/{active}"
        version = _response_result(get(version_target))
        if (version.get("id"), version.get("workflow_id"), version.get("class_name")) != (
            active, scope.workflow_id, _WORKFLOW_CLASS
        ):
            raise ValueError("Workflow version ownership mismatch")
        provenance = {"target": target, "version_target": version_target, "caller": caller,
                      "version_id": active}
        projection = {"id": scope.workflow_id, "version_id": active}
    else:
        worker = workers[role]
        identity_target = f"/workers/workers/{worker['id']}"
        identity = _response_result(get(identity_target))
        if (identity.get("id"), identity.get("name")) != (worker["id"], worker["name"]):
            raise ValueError("Worker ownership mismatch")
        target = f"/workers/scripts/{worker['name']}/deployments"
        deployments = _response_result(get(target)).get("deployments")
        if type(deployments) is not list or not deployments or type(deployments[0]) is not dict:
            raise ValueError("missing active deployment")
        deployment = deployments[0]
        active = _active_version(role, deployment, scope.workflow_id)
        deployment_id = deployment["id"]
        if not (_identifier(active) and _identifier(deployment_id)):
            raise ValueError("invalid deployment identifiers")
        provenance = {"identity_target": identity_target, "target": target,
                      "deployment_id": deployment_id, "version_id": active, "percentage": 100}
        projection = {"id": deployment_id, "versions": [{"version_id": active, "percentage": 100}]}
    _save(directory / f"{role}.json", _json_bytes(provenance))
    return _json_bytes({"success": True, "result": projection})


def _reader(argv):
    """One foreground process with a whole-operation timer and sanitized exits."""
    operation, budget, bearer_env, config, directory, step = argv
    timeout = float(budget)
    if not math.isfinite(timeout) or timeout <= 0:
        return 1
    # The watchdog covers blocked DNS, TLS, headers and body reads across the entire role.
    watchdog = threading.Timer(timeout, os._exit, args=(124,))
    watchdog.daemon = True
    watchdog.start()
    try:
        pins = json.loads(config)
        scope = ProbeReadScope(**pins["scope"])
        bearer = os.environ[bearer_env]
        if not bearer or any(character.isspace() for character in bearer):
            return 1

        def get(target):
            return _get(pins["account_id"], bearer, target, timeout)

        if operation == "instance":
            raw = get(scope.instance_target)
        elif operation == "step":
            raw = get(scope.step_target(step))
        else:
            raw = _active_read(get, operation, scope, pins["workers"], Path(directory))
        sys.stdout.buffer.write(raw)
        sys.stdout.buffer.flush()
    except TimeoutError:
        return 124
    except ReadFailure as exc:
        return {"authorization_denied": 77, "invalid_response": 65}.get(exc.status, 1)
    except (ValueError, RecursionError):
        return 65
    except (KeyError, OSError, http.client.HTTPException):
        return 1
    finally:
        watchdog.cancel()
    return 0


class EvidenceCollector:
    """One owned instance and its version rechecks, split around operator trace collection."""

    def __init__(self, *, account_id, scope, workers, bearer_env, directory, stopped):
        # Take a snapshot of externally verified pins before the operator creates the instance.
        if (set(workers) != set(_WORKERS) or not _identifier(account_id)
                or not all(_identifier(value) for value in scope.identity().values())
                or any(set(worker) != {"id", "name", "version_id"}
                       or not all(_identifier(value) for value in worker.values())
                       for worker in workers.values())
                or any(len({worker[key] for worker in workers.values()}) != len(_WORKERS)
                       for key in ("id", "name"))):
            raise ValueError("expected exact owned Workflow, instance and Worker pins")
        self.scope = scope
        self.pinned_versions = {
            "workflow": scope.workflow_version_id,
            **{role: workers[role]["version_id"] for role in _WORKERS},
        }
        self._config = _json_bytes({
            "account_id": account_id, "scope": scope.identity(), "workers": workers,
        }).decode("utf-8")
        self._bearer_env = bearer_env
        self._stopped = stopped
        self.directory = Path(directory).resolve()
        self.directory.mkdir(mode=0o700)
        self._roles = self.directory / "versions"
        self._roles.mkdir(mode=0o700)
        self.receipt = {
            "verdict": "not_hosted_qualified",
            "account_id": account_id,
            "owned_identity": scope.identity(),
            "workers": {role: worker.copy() for role, worker in workers.items()},
            "output_and_versions_match": False,
        }
        self.evidence_deadline = None
        self._persist()

    def _persist(self):
        _save(self.directory / "receipt.json", _json_bytes(self.receipt))

    def _command(self, operation, timeout, step=""):
        return [sys.executable, "-EB", str(Path(__file__).resolve()), operation, str(min(timeout, _READ_SECONDS)),
                self._bearer_env, self._config, str(self._roles), step]

    def _read(self, operation, deadline, step=""):
        if self._stopped():
            raise ReadFailure("stopped")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ReadFailure("deadline_elapsed")
        try:
            response = subprocess.run(
                self._command(operation, remaining, step), timeout=remaining,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired:
            raise ReadFailure("read_timed_out") from None
        except OSError:
            raise ReadFailure("read_failed") from None
        observed = time.monotonic()
        observed_at_utc_ms = time.time_ns() // 1_000_000
        if response.returncode:
            status = {77: "authorization_denied", 124: "read_timed_out", 65: "invalid_response"}
            raise ReadFailure(status.get(response.returncode, "read_failed"))
        if observed >= deadline:
            raise ReadFailure("deadline_elapsed")
        return response.stdout, observed, observed_at_utc_ms

    def collect_instance(self, create_raw, *, created_at, created_at_utc_ms):
        """Perform the exact poll and one independent full-step read after acknowledged create."""
        if "created_at_utc_ms" in self.receipt:
            raise ValueError("instance collection is single-use")
        if (not math.isfinite(created_at) or created_at > time.monotonic()
                or not _valid_read_observation(1, created_at_utc_ms)):
            raise ValueError("expected pre-create monotonic and UTC times")
        self.receipt["created_at_utc_ms"] = created_at_utc_ms
        try:
            self._collect_instance(create_raw, created_at)
        except ReadFailure as exc:
            self.receipt["collection_failure"] = {"status": exc.status}
            if exc.status in ("stopped", "authorization_denied"):
                self.evidence_deadline = None
        except (ValueError, RecursionError):
            self.receipt["collection_failure"] = {"status": "invalid_response"}
        finally:
            self._persist()
        return self.receipt

    def _collect_instance(self, create_raw, created_at):
        scope = self.scope
        created = _response_result(create_raw)
        if (created.get("id"), created.get("workflow_id"), created.get("version_id")) != (
            scope.instance_id, scope.workflow_id, scope.workflow_version_id
        ):
            raise ReadFailure("create_identity_mismatch")
        self.receipt["create_identity"] = "exact"
        sequence = 0
        settle_deadline = created_at + 60
        while True:
            sequence += 1
            self.receipt["instance_poll"] = {"sequence": sequence, "target": scope.instance_target}
            raw, observed, utc_ms = self._read("instance", settle_deadline)
            result = _response_result(raw)
            status = result.get("status")
            if status in _TERMINAL:
                self.receipt["instance_terminal"] = {"status": status, "sequence": sequence,
                                                     "observed_at_utc_ms": utc_ms}
                _save(self.directory / "terminal-instance.raw.json", raw)
            selected = record_instance_preview(
                self.receipt, raw, scope, request_target=scope.instance_target,
                sequence=sequence, observed_at_utc_ms=utc_ms,
            )
            self._persist()
            if status in _TERMINAL:
                break
            if status not in _PENDING:
                raise ReadFailure("unknown_instance_status")
            _, conflicts = _check_echoes(result, {**_owned_echo_expectations(scope), "id": scope.instance_id})
            if conflicts:
                raise ReadFailure("instance_identity_mismatch")
            # A later status poll follows only a valid nonterminal response.
            time.sleep(min(1, max(0, settle_deadline - time.monotonic())))

        if status != "complete":
            raise ReadFailure("instance_not_complete")
        self.evidence_deadline = observed + 180
        if not selected:
            raise ReadFailure("unresolved_instance_preview")

        step_name = self.receipt["instance_output_preview"]["step"]
        step = next(row for row in result["steps"] if row.get("type") == "step")
        config = step.get("config")
        retries = config.get("retries") if type(config) is dict else None
        limit = retries.get("limit") if type(retries) is dict else None
        if type(limit) is not int or limit != 0 or config.get("timeout") != "3 seconds":
            raise ReadFailure("unexpected_attempt_config")
        self.receipt["instance_attempt"] = {"step": step_name, "successful_attempts": 1,
                                            "retry_limit": 0, "timeout_seconds": 3}
        self.receipt["full_step_target"] = scope.step_target(step_name)
        self._persist()

        raw, _, utc_ms = self._read("step", self.evidence_deadline, step_name)
        _save(self.directory / "full-step.raw.json", raw)
        self.receipt["full_step_observed_at_utc_ms"] = utc_ms
        response = _decode_json(raw.decode("utf-8"))
        if type(response) is dict:
            body = response.get("result", response)
            if "event_type" in response or (type(body) is dict and "event_type" in body):
                raise ReadFailure("wrong_full_step_type")
            if any("status" in value and value["status"] != "complete"
                   for value in (response, body) if type(value) is dict):
                raise ReadFailure("full_step_not_complete")
        if not record_full_step_output(
            self.receipt, raw, scope, request_target=scope.step_target(step_name),
            sequence=1, observed_at_utc_ms=utc_ms,
        ) or self.receipt["full_step_output"]["status"] != "exact":
            raise ReadFailure("unresolved_full_step")

    def recheck_versions(self):
        """Run the four role readers before teardown, including unresolved completed runs."""
        if "active_version_rechecks" in self.receipt:
            raise ValueError("active version collection is single-use")
        if self.evidence_deadline is None:
            raise ValueError("active rechecks require a completed run without STOP or denial")

        def command_for_role(role, timeout):
            if self._stopped():
                raise ReadFailure("stopped")
            return self._command(role, timeout)

        try:
            try:
                record_active_version_rechecks(
                    self.receipt, self.pinned_versions, self.scope.workflow_id,
                    command_for_role, self.evidence_deadline,
                )
            except ReadFailure as exc:
                self.receipt["collection_failure"] = {"status": exc.status}
            checks = self.receipt["active_version_rechecks"]
            for role, check in checks.items():
                if check["status"] in ("exact", "version_mismatch"):
                    check["source"] = json.loads((self._roles / f"{role}.json").read_bytes())
            if self._stopped():
                self.receipt["collection_failure"] = {"status": "stopped"}
            self.receipt["output_and_versions_match"] = (
                "collection_failure" not in self.receipt
                and output_version_subchecks_match(self.receipt, self.scope, self.pinned_versions)
            )
        finally:
            self._persist()
        return self.receipt


if __name__ == "__main__":
    sys.exit(_reader(sys.argv[1:]))
