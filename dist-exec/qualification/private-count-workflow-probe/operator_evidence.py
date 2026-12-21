"""Receipt checks for the unsigned COUNT probe's pre-teardown reads."""

from decimal import Decimal, InvalidOperation
import json
import subprocess
import time


EXPECTED_OUTPUT = {"status": 404, "error": "not_found"}
VERSION_ROLES = ("workflow", "caller", "dispatch", "stand_in")
_INSTANCE_READ_LABEL = "completed_instance_get"
_MISSING = object()
_JSON_TYPES = {
    dict: "object", list: "array", str: "string", int: "integer",
    Decimal: "number", bool: "boolean", type(None): "null",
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


def _valid_instance_read(sequence, observed_at_utc_ms):
    return (
        type(sequence) is int and 1 <= sequence <= 2**31 - 1
        and type(observed_at_utc_ms) is int and 0 <= observed_at_utc_ms < 253_402_300_800_000
    )


def record_instance_preview(receipt, raw, *, sequence, observed_at_utc_ms):
    """Record the first selected completed GET using its unmodified response bytes."""
    if "instance_output_preview" in receipt:
        return
    if type(raw) is not bytes:
        raise TypeError("expected raw instance response bytes")
    if not _valid_instance_read(sequence, observed_at_utc_ms):
        raise ValueError("invalid instance read sequence or UTC observation time")

    preview = {
        "read": {
            "label": _INSTANCE_READ_LABEL, "sequence": sequence, "observed_at_utc_ms": observed_at_utc_ms,
        },
        "typed_match": "unrecognized",
    }
    try:
        result = _response_result(raw)
    except (ValueError, RecursionError):
        preview["shape"] = {"response": "invalid"}
        receipt["instance_output_preview"] = preview
        return
    if result.get("status") != "complete":
        raise ValueError("instance has not completed")

    value = result.get("output", _MISSING)
    shape = {
        "wire_type": "missing" if value is _MISSING else _JSON_TYPES.get(type(value), "other"),
    }
    preview["shape"] = shape
    receipt["instance_output_preview"] = preview
    if type(value) is str:
        try:
            value = _decode_json(value)
        except (ValueError, RecursionError):
            shape["decoded_type"] = "invalid_json"
            return
        shape["decoded_type"] = _JSON_TYPES[type(value)]

    if type(value) is dict:
        shape["fields"] = {
            key: _JSON_TYPES.get(type(value[key]), "other") if key in value else "missing"
            for key in EXPECTED_OUTPUT
        }
        shape["has_extra_fields"] = bool(value.keys() - EXPECTED_OUTPUT.keys())
        if EXPECTED_OUTPUT.keys() <= value.keys():
            preview["typed_match"] = "exact" if _exact_output(value) else "contradictory"


def record_full_step_output(receipt, value):
    """Record the independently extracted, decoded full-step output."""
    matches = _exact_output(value)
    receipt["full_step_output"] = {"exact_typed_match": matches}
    if matches:
        receipt["full_step_output"]["typed_output"] = EXPECTED_OUTPUT.copy()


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


def output_and_versions_match(receipt, pinned_versions):
    """The output and version gate is conjunctive with the other runbook checks."""
    preview = receipt.get("instance_output_preview", {})
    read = preview.get("read", {})
    full_step = receipt.get("full_step_output", {})
    rechecks = receipt.get("active_version_rechecks", {})
    return (
        read.get("label") == _INSTANCE_READ_LABEL
        and _valid_instance_read(read.get("sequence"), read.get("observed_at_utc_ms"))
        and preview.get("typed_match") == "exact"
        and full_step.get("exact_typed_match") is True
        and _exact_output(full_step.get("typed_output"))
        and all(
            pinned_versions.get(role) and rechecks.get(role) == {
                "status": "exact", "version_id": pinned_versions[role],
            }
            for role in VERSION_ROLES
        )
    )
