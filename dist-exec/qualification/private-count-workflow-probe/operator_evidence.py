"""Receipt checks for the unsigned COUNT probe's pre-teardown reads."""

import json
import time


EXPECTED_OUTPUT = {"status": 404, "error": "not_found"}
VERSION_ROLES = ("workflow", "caller", "dispatch", "stand_in")
_MISSING = object()
_JSON_TYPES = {
    dict: "object", list: "array", str: "string", int: "integer",
    float: "number", bool: "boolean", type(None): "null",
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


def record_instance_preview(receipt, result):
    """Call at the completed instance GET, before the next read."""
    if result.get("status") != "complete":
        raise ValueError("instance has not completed")

    value = result.get("output", _MISSING)
    shape = {
        "wire_type": "missing" if value is _MISSING else _JSON_TYPES.get(type(value), "other"),
    }
    preview = receipt["instance_output_preview"] = {"shape": shape, "typed_match": "unrecognized"}
    if type(value) is str:
        try:
            value = json.loads(value, object_pairs_hook=_unique_object)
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


def record_active_version_rechecks(receipt, pinned_versions, read_active_version, deadline, *, clock=time.monotonic):
    """Use the existing absolute monotonic deadline and the authorized exact readers."""
    checks = receipt["active_version_rechecks"] = {
        role: {"status": "not_attempted"} for role in VERSION_ROLES
    }
    for role, check in checks.items():
        if clock() >= deadline:
            check["status"] = "deadline_elapsed"
            continue
        pinned = pinned_versions.get(role)
        if type(pinned) is not str or not pinned:
            check["status"] = "missing_pin"
            continue
        try:
            observed = read_active_version(role, deadline)
        except PermissionError:
            check["status"] = "authorization_denied"
            break
        except TimeoutError:
            check["status"] = "read_timed_out"
            continue
        except Exception:
            check["status"] = "read_failed"
            continue

        if clock() >= deadline:
            check["status"] = "deadline_elapsed"
        elif type(observed) is not str or not observed:
            check["status"] = "missing_version"
        elif observed != pinned:
            check["status"] = "version_mismatch"
        else:
            check.update(status="exact", version_id=pinned)


def output_and_versions_match(receipt, pinned_versions):
    """The output and version gate is conjunctive with the other runbook checks."""
    full_step = receipt.get("full_step_output", {})
    rechecks = receipt.get("active_version_rechecks", {})
    return (
        receipt.get("instance_output_preview", {}).get("typed_match") == "exact"
        and full_step.get("exact_typed_match") is True
        and _exact_output(full_step.get("typed_output"))
        and all(
            pinned_versions.get(role) and rechecks.get(role) == {
                "status": "exact", "version_id": pinned_versions[role],
            }
            for role in VERSION_ROLES
        )
    )
