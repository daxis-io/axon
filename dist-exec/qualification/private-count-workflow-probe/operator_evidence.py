"""Offline receipt subchecks. The operator owns authenticated reads and the hosted verdict."""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json
import subprocess
import time
from urllib.parse import quote


EXPECTED_OUTPUT = {"status": 404, "error": "not_found"}
VERSION_ROLES = ("workflow", "caller", "dispatch", "stand_in")
_INSTANCE_READ_LABEL = "completed_instance_get"
_STEP_READ_LABEL = "full_step_get"
_STEP_NAME = "private-count-transport"
_JSON_TYPES = {
    dict: "object", list: "array", str: "string", int: "integer",
    Decimal: "number", bool: "boolean", type(None): "null",
}


@dataclass(frozen=True)
class ProbeReadScope:
    """Owned read identities pinned by the operator launcher."""

    workflow_id: str
    workflow_name: str
    instance_id: str
    workflow_version_id: str

    def __post_init__(self):
        if not all(type(value) is str and value for value in self.identity().values()):
            raise ValueError("expected owned Workflow and instance identities")

    @property
    def instance_path(self):
        return f"/workflows/{quote(self.workflow_name, safe='')}/instances/{quote(self.instance_id, safe='')}"

    @property
    def instance_target(self):
        return f"{self.instance_path}?simple=false&order=asc"

    def step_target(self, step_name):
        return f"{self.instance_path}/step?name={quote(step_name, safe='')}&type=step"

    def identity(self):
        return {
            "workflow_id": self.workflow_id, "workflow_name": self.workflow_name, "instance_id": self.instance_id,
            "workflow_version_id": self.workflow_version_id,
        }


def _exact_output(value):
    return (
        type(value) is dict
        and value.keys() == EXPECTED_OUTPUT.keys()
        and type(value["status"]) is int
        and type(value["error"]) is str
        and value == EXPECTED_OUTPUT
    )


def _unique_object(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate JSON key")
    return value


def _invalid_constant(_value):
    raise ValueError("non-JSON constant")


def _decode_json(text):
    try:
        return json.loads(text, object_pairs_hook=_unique_object, parse_constant=_invalid_constant, parse_float=Decimal)
    except InvalidOperation as exc:
        raise ValueError("invalid JSON number") from exc


def _response_result(raw):
    response = _decode_json(raw.decode("utf-8"))
    if type(response) is not dict or response.get("success") is not True or type(response.get("result")) is not dict:
        raise ValueError("expected a successful result object")
    return response["result"]


def _owned_echo_expectations(scope):
    return {
        "workflowId": scope.workflow_id, "workflow_id": scope.workflow_id,
        "workflowName": scope.workflow_name, "workflow_name": scope.workflow_name,
        "instanceId": scope.instance_id, "instance_id": scope.instance_id,
        "versionId": scope.workflow_version_id, "version_id": scope.workflow_version_id,
    }


def _check_echoes(result, expected):
    matched = {}
    conflicts = []
    for key, value in expected.items():
        if key in result:
            if result[key] == value:
                matched[key] = result[key]
            else:
                conflicts.append(key)
    return matched, conflicts


def _is_probe_step(name):
    return type(name) is str and (
        name == _STEP_NAME or (name.startswith(f"{_STEP_NAME}-") and len(name) > len(_STEP_NAME) + 1)
    )


def _completed_step_name(result):
    rows = result.get("steps")
    if type(rows) is not list or any(type(row) is not dict for row in rows):
        return None
    steps = [row for row in rows if row.get("type") == "step"]
    if len(steps) != 1 or steps[0].get("success") is not True or not _is_probe_step(steps[0].get("name")):
        return None
    attempts = steps[0].get("attempts")
    if type(attempts) is not list or len(attempts) != 1 or type(attempts[0]) is not dict:
        return None
    return steps[0]["name"] if attempts[0].get("success") is True else None


def _valid_read_observation(sequence, observed_at_utc_ms):
    return (
        type(sequence) is int and 1 <= sequence <= 2**31 - 1
        and type(observed_at_utc_ms) is int and 0 <= observed_at_utc_ms < 253_402_300_800_000
    )


def _read_observation(sequence, observed_at_utc_ms, label):
    if not _valid_read_observation(sequence, observed_at_utc_ms):
        raise ValueError("invalid read sequence or UTC observation time")
    return {"sequence": sequence, "observed_at_utc_ms": observed_at_utc_ms, "label": label}


def record_instance_preview(receipt, raw, scope, *, request_target, sequence, observed_at_utc_ms):
    """Return true only when this read selects the first owned, completed poll."""
    if "instance_output_preview" in receipt:
        return False
    if type(raw) is not bytes:
        raise TypeError("expected raw instance response bytes")
    read = _read_observation(sequence, observed_at_utc_ms, "instance_get")
    conflicts = []
    if request_target != scope.instance_target:
        status = "wrong_target"
    else:
        read["request_target"] = request_target
        try:
            result = _response_result(raw)
        except (ValueError, RecursionError):
            result = None
        if type(result) is not dict or type(result.get("status")) is not str:
            status = "invalid_response"
        elif result["status"] != "complete":
            status = "not_complete"
        elif "output" not in result or "versionId" not in result or type(result.get("trigger")) is not dict:
            status = "incomplete_response"
        else:
            echoes, conflicts = _check_echoes(result, {**_owned_echo_expectations(scope), "id": scope.instance_id})
            if result["trigger"].get("source") != "api":
                conflicts.append("trigger.source")
            step_name = _completed_step_name(result)
            if conflicts:
                status = "identity_mismatch"
            elif step_name is None:
                status = "unidentified_step"
            else:
                receipt["instance_output_preview"] = {
                    "read": {**read, "label": _INSTANCE_READ_LABEL}, "owned_identity": scope.identity(),
                    "response_echoes": {**echoes, "trigger.source": result["trigger"]["source"]},
                    "step": step_name, **_preview_shape(result["output"]),
                }
                return True

    diagnostic = receipt["unselected_instance_poll"] = {**read, "status": status}
    if conflicts:
        diagnostic["conflicting_fields"] = conflicts
    return False


def _preview_shape(value):
    shape = {"wire_type": _JSON_TYPES[type(value)]}
    preview = {"shape": shape, "typed_match": "unrecognized"}
    if type(value) is str:
        try:
            value = _decode_json(value)
        except (ValueError, RecursionError):
            shape["decoded_type"] = "invalid_json"
            return preview
        shape["decoded_type"] = _JSON_TYPES[type(value)]

    if type(value) is dict:
        shape["fields"] = {
            key: _JSON_TYPES.get(type(value[key]), "other") if key in value else "missing"
            for key in EXPECTED_OUTPUT
        }
        shape["has_extra_fields"] = bool(value.keys() - EXPECTED_OUTPUT.keys())
        if EXPECTED_OUTPUT.keys() <= value.keys():
            preview["typed_match"] = "exact" if _exact_output(value) else "contradictory"
    return preview


def _record_step_diagnostic(receipt, read, status, *, conflict=False, fields=(), observed_status=None):
    diagnostic = {"read": read, "status": status}
    if fields:
        diagnostic["conflicting_fields"] = fields
    if observed_status is not None:
        diagnostic["observed_status"] = observed_status
    receipt["full_step_read_diagnostic"] = diagnostic
    if conflict:
        receipt.setdefault("full_step_read_conflict", diagnostic)


def record_full_step_output(receipt, raw, scope, *, request_target, sequence, observed_at_utc_ms):
    """Select the first complete output from the pinned independent step read."""
    if type(raw) is not bytes:
        raise TypeError("expected raw step response bytes")
    read = _read_observation(sequence, observed_at_utc_ms, _STEP_READ_LABEL)
    preview = receipt.get("instance_output_preview", {})
    step_name = preview.get("step")
    if (preview.get("owned_identity") != scope.identity() or not _is_probe_step(step_name)
            or preview.get("read", {}).get("request_target") != scope.instance_target):
        _record_step_diagnostic(receipt, read, "missing_selected_step")
        return False
    if request_target != scope.step_target(step_name):
        _record_step_diagnostic(receipt, read, "wrong_target", conflict=True)
        return False
    read["request_target"] = request_target
    expected = {**_owned_echo_expectations(scope), "name": step_name, "type": "step"}
    selected = receipt.get("full_step_output")
    echoes = {}
    try:
        response = _decode_json(raw.decode("utf-8"))
        if type(response) is not dict:
            raise ValueError("expected a step object")
        wrapped = "result" in response
        result = response["result"] if wrapped else response
        result_status = result.get("status") if type(result) is dict else None
        status_conflict = selected is not None and any(
            type(claim) is str and claim.strip() and claim != "complete"
            for claim in (response.get("status"), result_status)
        )
        if wrapped:
            # An ineligible envelope can still contradict a selected status after its echoes are checked.
            if not status_conflict and (response.get("success") is not True or any(
                field in response for field in ("status", "output", "end", "error")
            )):
                raise ValueError("expected an unambiguous successful step envelope")
            fields, conflicts = _check_echoes(response, expected)
            if conflicts:
                _record_step_diagnostic(receipt, read, "identity_mismatch", conflict=True, fields=conflicts)
                return False
            if fields:
                echoes["envelope"] = fields
        if type(result) is dict:
            fields, conflicts = _check_echoes(result, expected)
            if conflicts:
                _record_step_diagnostic(receipt, read, "identity_mismatch", conflict=True, fields=conflicts)
                return False
            if fields:
                echoes["step_object"] = fields
        if status_conflict:
            _record_step_diagnostic(receipt, read, "conflicting_status", conflict=True)
            return False
        if type(result) is not dict:
            raise ValueError("expected a step object")
        if result_status != "complete":
            raise ValueError("expected step status complete")
        if ("error" in result and result["error"] is not None) or result.get("success") is False:
            status = "step_failed"
        elif "error" not in result:
            status = "missing_error"
        else:
            if result.get("success", True) is not True or "output" not in result:
                raise ValueError("expected completed step output with null error")
            value = result["output"]
            if type(value) is str:
                value = _decode_json(value)
            status = "exact" if _exact_output(value) else "output_mismatch"
    except (ValueError, RecursionError):
        _record_step_diagnostic(receipt, read, "invalid_response")
        return False
    if selected is not None:
        conflict = (status == "missing_error" or selected.get("status") != status
                    or selected.get("read", {}).get("request_target") != request_target)
        _record_step_diagnostic(receipt, read, "conflicting_output" if conflict else "repeated_output",
                                conflict=conflict, observed_status=status)
        return False
    step = receipt["full_step_output"] = {
        "owned_identity": scope.identity(), "endpoint_step": step_name, "read": read,
        "status": status, "response_shape": "result_envelope" if wrapped else "top_level", "response_echoes": echoes,
    }
    if status == "exact":
        step["typed_output"] = EXPECTED_OUTPUT.copy()
    return True


def _active_version(role, result, workflow_id):
    if role == "workflow":
        if result.get("id") != workflow_id:
            raise ValueError("unexpected Workflow identity")
        version = result.get("version_id")
    else:
        deployment_id = result.get("id")
        versions = result.get("versions")
        if type(deployment_id) is not str or not deployment_id or type(versions) is not list or len(versions) != 1:
            raise ValueError("expected one active deployment version")
        version_row = versions[0]
        if type(version_row) is not dict:
            raise ValueError("invalid deployment version row")
        percentage = version_row.get("percentage")
        if type(percentage) not in (int, Decimal) or percentage != 100:
            raise ValueError("expected a 100 percent deployment")
        version = version_row.get("version_id")
    if type(version) is not str or not version:
        raise ValueError("invalid active version ID")
    return version


def record_active_version_rechecks(receipt, pinned_versions, workflow_id, command_for_role, deadline):
    """Run the authorized, foreground, single-process readers within a monotonic deadline."""
    checks = receipt["active_version_rechecks"] = {
        role: {"status": "not_attempted"} for role in VERSION_ROLES
    }
    for role, check in checks.items():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            check["status"] = "deadline_elapsed"
            continue
        pinned = pinned_versions.get(role)
        if type(pinned) is not str or not pinned:
            check["status"] = "missing_pin"
            continue
        if role == "workflow" and (type(workflow_id) is not str or not workflow_id):
            check["status"] = "missing_pin"
            continue
        try:
            command = command_for_role(role, remaining)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                check["status"] = "deadline_elapsed"
                continue
            response = subprocess.run(
                command, timeout=remaining, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired:
            check["status"] = "read_timed_out"
            continue
        except (OSError, TypeError, ValueError):
            check["status"] = "read_failed"
            continue

        if response.returncode == 77:
            check["status"] = "authorization_denied"
            break
        if response.returncode == 124:
            check["status"] = "read_timed_out"
            continue
        if response.returncode != 0:
            check["status"] = "read_failed"
            continue
        if time.monotonic() >= deadline:
            check["status"] = "deadline_elapsed"
            continue
        try:
            observed = _active_version(role, _response_result(response.stdout), workflow_id)
        except (ValueError, RecursionError):
            check["status"] = "invalid_response"
            continue
        if time.monotonic() >= deadline:
            check["status"] = "deadline_elapsed"
        elif observed != pinned:
            check["status"] = "version_mismatch"
        else:
            check.update(status="exact", version_id=pinned)
            if role == "workflow":
                check["workflow_id"] = workflow_id


def output_version_subchecks_match(receipt, scope, pinned_versions):
    """Compare recorded output and version facts without determining a hosted verdict."""
    preview = receipt.get("instance_output_preview", {})
    read = preview.get("read", {})
    full_step = receipt.get("full_step_output", {})
    step_read = full_step.get("read", {})
    rechecks = receipt.get("active_version_rechecks", {})
    return (
        read.get("label") == _INSTANCE_READ_LABEL
        and _valid_read_observation(read.get("sequence"), read.get("observed_at_utc_ms"))
        and read.get("request_target") == scope.instance_target
        and preview.get("owned_identity") == scope.identity()
        and preview.get("typed_match") == "exact"
        and full_step.get("owned_identity") == scope.identity()
        and _is_probe_step(preview.get("step"))
        and full_step.get("endpoint_step") == preview["step"]
        and step_read.get("label") == _STEP_READ_LABEL
        and _valid_read_observation(step_read.get("sequence"), step_read.get("observed_at_utc_ms"))
        and step_read.get("request_target") == scope.step_target(preview["step"])
        and "full_step_read_conflict" not in receipt
        and full_step.get("status") == "exact"
        and _exact_output(full_step.get("typed_output"))
        and pinned_versions.get("workflow") == scope.workflow_version_id
        and rechecks.get("workflow", {}).get("workflow_id") == scope.workflow_id
        and all(
            pinned_versions.get(role)
            and rechecks.get(role, {}).get("status") == "exact"
            and rechecks[role].get("version_id") == pinned_versions[role]
            for role in VERSION_ROLES
        )
    )
