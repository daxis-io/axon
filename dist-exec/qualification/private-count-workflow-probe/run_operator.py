"""Single-use orchestration for the disposable unsigned COUNT Workflow probe."""

import hashlib
import math
import os
import time
from pathlib import Path

from collect_evidence import (
    _TERMINAL,
    EvidenceCollector,
    ReadFailure,
    _identifier,
    _json_bytes,
    _response_result,
    _save,
)
from operator_evidence import ProbeReadScope, _check_echoes, _owned_echo_expectations

PROVISION_ORDER = ("stand_in", "dispatch", "caller")


def _require(condition, status):
    if not condition:
        raise ReadFailure(status)


def _failure(exc):
    if isinstance(exc, ReadFailure):
        return exc.status
    if isinstance(exc, TimeoutError):
        return "timed_out"
    if isinstance(exc, KeyboardInterrupt):
        return "interrupted"
    if isinstance(exc, OSError):
        return "io_failed"
    return "unverified"


def _persist(path, receipt):
    raw = _json_bytes(receipt)
    _save(path, raw)
    _save(path.with_suffix(".sha256"), (hashlib.sha256(raw).hexdigest() + "\n").encode())


def _match_instance(result, scope):
    return (result.get("id"), result.get("workflow_id"), result.get("version_id")) == (
        scope.instance_id, scope.workflow_id, scope.workflow_version_id,
    )


def _instance_status(io, scope, deadline):
    result = _response_result(io.request("GET", scope.instance_target, None, deadline))
    _, conflicts = _check_echoes(result, {**_owned_echo_expectations(scope), "id": scope.instance_id})
    _require(not conflicts, "instance_identity_unverified")
    return result.get("status")


def _teardown(io, receipt, scope, deadline, directory):
    """Stop at the first unverified dependent. Leave remaining resources in the journal."""
    cleanup = receipt["cleanup"]

    def checkpoint():
        # A broken receipt destination must never prevent the next owned deletion.
        try:
            _persist(directory / "cleanup.json", cleanup)
        except OSError:
            pass

    pending = receipt.get("pending")
    if pending == "instance":
        entry = cleanup["instance"] = {"id": scope.instance_id, "status": "unresolved"}
        try:
            io.verify_absent("instance", scope.instance_id, scope.instance_id, deadline)
            entry["absence_at_readback"] = True
        except (Exception, KeyboardInterrupt) as exc:
            entry["reason"] = _failure(exc)
        finally:
            checkpoint()
        # A late create can still race the readback. Keep the Workflow and its dependencies.
        return
    for resource in reversed(receipt["owned"]):
        role, name, resource_id = (resource[key] for key in ("role", "name", "id"))
        entry = cleanup[role] = {"id": resource_id, "status": "unresolved"}
        try:
            _require(time.monotonic() < deadline, "deadline_elapsed")
            io.assert_exclusive(deadline)
            if role == "instance":
                # Acknowledgement bound ownership. Read the exact identity again before deleting.
                target = scope.instance_path
                io.verify_owned("workflow", scope.workflow_name, scope.workflow_id, deadline)
                io.verify_instance(scope, deadline)
                terminal = _instance_status(io, scope, deadline)
                if terminal not in _TERMINAL:
                    settle = min(deadline, time.monotonic() + 60)
                    io.request("PATCH", f"{target}/status", {"status": "terminate", "rollback": False}, settle)
                    while True:
                        _require(time.monotonic() < settle, "termination_unresolved")
                        terminal = _instance_status(io, scope, settle)
                        if terminal in _TERMINAL:
                            break
                        time.sleep(min(1, max(0, settle - time.monotonic())))
                entry["terminal_status"] = terminal
                io.assert_exclusive(deadline)
                io.verify_instance(scope, deadline)
                result = _response_result(io.request("DELETE", target, None, deadline))
                _require(result.get("instanceId") == resource_id, "deletion_echo_mismatch")
                io.verify_absent(role, name, resource_id, deadline)
            else:
                # An ambiguous caller activation may have created a dependent Workflow.
                if pending == "caller_activation":
                    raise ReadFailure("workflow_ownership_unresolved")
                io.verify_owned(role, name, resource_id, deadline)
                target = f"/workflows/{name}" if role == "workflow" else f"/workers/workers/{resource_id}"
                io.request("DELETE", target, None, deadline)
                io.verify_absent(role, name, resource_id, deadline)
            entry["status"] = "absent"
        except (Exception, KeyboardInterrupt) as exc:
            entry["reason"] = _failure(exc)
        finally:
            checkpoint()
        if entry["status"] != "absent":
            break


def run_unsigned_count(
    io, *, names, account_id, bearer_env, state_root, stopped, collector_factory=EvidenceCollector,
    provision_seconds=120, cleanup_seconds=120,
):
    """Run once under the private adapter's exclusive writer and STOP gates.

    Adapter calls must honor the absolute monotonic deadline, avoid retries and
    redirects, and raise on denial, mismatch, or incomplete evidence.
    """
    roles = (*PROVISION_ORDER, "workflow", "instance")
    if (set(names) != set(roles) or len(set(names.values())) != len(roles)
            or not all(_identifier(name) for name in (*names.values(), account_id))
            or len(names["instance"]) > 100
            or not all(math.isfinite(seconds) and seconds > 0 for seconds in (provision_seconds, cleanup_seconds))
            or not os.environ.get(bearer_env)):
        raise ValueError("expected five distinct owned names, positive budgets, and inherited authorization")

    # The stable operator root is shared across invocations. Reserve every disposable
    # name permanently, including names in partially reserved runs.
    root = Path(state_root).resolve(strict=True)
    if not root.is_dir() or root.stat().st_uid != os.getuid() or root.stat().st_mode & 0o077:
        raise ValueError("expected an owner-only operator state root")
    directory = root / f"run-{names['workflow']}"
    directory.mkdir(mode=0o700)
    for name in sorted(names.values()):
        (root / f"reserved-{name}").mkdir(mode=0o700)

    receipt = {"names": dict(names), "owned": [], "cleanup": {}, "status": "unresolved"}
    scope = None

    def checkpoint():
        _persist(directory / "operator.json", receipt)

    def guard(deadline):
        _require(not stopped(), "stopped")
        _require(time.monotonic() < deadline, "deadline_elapsed")
        io.assert_exclusive(deadline)

    def own(role, resource_id):
        _require(_identifier(resource_id) and all(
            row["id"] != resource_id for row in receipt["owned"]
        ), "ownership_unverified")
        receipt["owned"].append({"role": role, "name": names[role], "id": resource_id})
        receipt.pop("pending")
        checkpoint()

    try:
        deadline = time.monotonic() + provision_seconds
        guard(deadline)
        io.preflight(names, deadline)
        workers = {}
        for role in PROVISION_ORDER:
            guard(deadline)
            name = names[role]
            receipt["pending"] = role
            checkpoint()
            raw = io.request("POST", "/workers/workers", {
                "name": name, "subdomain": {"enabled": False, "previews_enabled": False},
            }, deadline)
            worker = _response_result(raw)
            _require(worker.get("name") == name and worker.get("id") != name, "ownership_unverified")
            own(role, worker.get("id"))
            guard(deadline)
            if role == "caller":
                receipt["pending"] = "caller_activation"
                checkpoint()
            pin = io.install(role, name, worker["id"], deadline)
            _require(_identifier(pin), "invalid_worker_pin")
            workers[role] = {"id": worker["id"], "name": name, "version_id": pin}
        guard(deadline)
        workflow_id, version_id = io.create_workflow(names, workers, deadline)
        own("workflow", workflow_id)
        _require(_identifier(version_id), "invalid_workflow_pin")
        scope = ProbeReadScope(workflow_id, names["workflow"], names["instance"], version_id)
        deployments = io.verify_before_create(scope, workers, deadline)
        _require(set(deployments) == set(PROVISION_ORDER)
                 and all(_identifier(value) for value in deployments.values()), "deployment_pins_unverified")
        receipt["workers"] = workers
        receipt["deployments"] = deployments
        receipt["workflow_version_id"] = version_id
        collector = collector_factory(
            account_id=account_id, scope=scope, workers=workers, bearer_env=bearer_env,
            directory=directory / "evidence", stopped=stopped,
        )
        observation = collector.observe_workflow_version_before_create(deadline)
        _require("pre_create" in observation, observation.get("pre_create_failure", "workflow_version_unverified"))
        guard(deadline)
        receipt["pending"] = "instance"
        checkpoint()
        if stopped():
            receipt.pop("pending")
            raise ReadFailure("stopped")
        created_at, utc_ms = time.monotonic(), time.time_ns() // 1_000_000
        create = io.request("POST", f"/workflows/{scope.workflow_name}/instances",
                            {"instance_id": scope.instance_id}, min(deadline, created_at + 60))
        _require(_match_instance(_response_result(create), scope), "create_identity_unverified")
        own("instance", scope.instance_id)
        evidence = collector.collect_instance(create, created_at=created_at, created_at_utc_ms=utc_ms)
        deadline = collector.evidence_deadline
        if deadline is None:
            raise ReadFailure(evidence.get("collection_failure", {}).get("status", "completion_unverified"))
        guard(deadline)
        io.verify_instance(scope, deadline)
        # The established persisted-trace procedure supplies sanitized provenance.
        try:
            # Reserve ten seconds each for the singleton snapshot, role readers, and revenue STOP read.
            trace = io.collect_trace(
                scope, workers, utc_ms, evidence["instance_terminal"]["observed_at_utc_ms"], deadline - 60,
            )
        except ReadFailure as exc:
            if exc.status in ("stopped", "authorization_denied", "authorization_unverified"):
                raise
            trace = {"status": "unresolved", "reason": exc.status}
        receipt["trace"] = trace
        checkpoint()
        guard(deadline)
        observation = collector.observe_workflow_version_after_completion()
        _require(observation.get("post_completion_failure") != "authorization_denied", "authorization_denied")
        collector.recheck_versions()
        guard(deadline)
        versions = evidence["active_version_rechecks"]
        _require(all(check["status"] != "authorization_denied" for check in versions.values()),
                 "authorization_denied")
        io.verify_revenue_stop(deadline)
        receipt["revenue_stop"] = "unchanged"
        observed_version = (
            observation["status"] == "matched"
            and all(versions[role]["status"] == "exact"
                    and versions[role]["source"]["deployment_id"] == deployments[role]
                    for role in PROVISION_ORDER)
            and (versions["workflow"]["status"] == "exact"
                 or versions["workflow"].get("source", {}).get("active_pointer") == "omitted")
            and evidence.get("instance_output_preview", {}).get("typed_match") == "exact"
            and evidence.get("full_step_output", {}).get("status") == "exact"
            and not evidence.get("full_step_read_conflict")
            and not evidence.get("collection_failure")
        )
        if (trace.get("status"), trace.get("dispatch_roots"), trace.get("stand_in_operations")) == (
            "exact", 1, 0,
        ) and observed_version:
            receipt["status"] = "evidence_matched"
    except (Exception, KeyboardInterrupt) as exc:
        receipt["failure"] = _failure(exc)
    finally:
        cleanup_deadline = time.monotonic() + cleanup_seconds
        try:
            checkpoint()
        except OSError:
            receipt["receipt_write_failed"] = True
        finally:
            _teardown(io, receipt, scope, cleanup_deadline, directory)
    receipt["accepted"] = (
        receipt["status"] == "evidence_matched" and "failure" not in receipt and not receipt.get("receipt_write_failed")
        and not stopped() and "pending" not in receipt and len(receipt["cleanup"]) == len(roles)
        and all(row["status"] == "absent" for row in receipt["cleanup"].values())
    )
    if receipt["accepted"]:
        receipt["observed_instance_version"] = receipt["workflow_version_id"]
    try:
        checkpoint()
    except OSError:
        receipt["receipt_write_failed"] = True
        receipt["accepted"] = False
        receipt.pop("observed_instance_version", None)
    return receipt
