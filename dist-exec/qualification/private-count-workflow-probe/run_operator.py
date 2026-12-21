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
from operator_evidence import (
    ProbeReadScope,
    _check_echoes,
    _exact_output,
    _owned_echo_expectations,
)

PROVISION_ORDER = ("stand_in", "dispatch", "caller")


class RequestNotSent(ReadFailure):
    """The adapter stopped before sending the named create request."""


class CallerInstallRefused(ReadFailure):
    """The adapter proved the refused caller install cannot leave a dependent Workflow."""


class WorkflowWriteRefused(ReadFailure):
    """The provider explicitly rejected the Workflow write without applying it."""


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
    # Publish the JSON last so a failed final write leaves the unresolved journal.
    _save(path.with_suffix(".sha256"), (hashlib.sha256(raw).hexdigest() + "\n").encode())
    _save(path, raw)


def _check_time(deadline):
    _require(time.monotonic() < deadline, "deadline_elapsed")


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
    if pending is not None:
        role = "workflow" if pending in ("caller_activation", "workflow_write") else pending
        name = receipt["names"][role]
        resource_id = name if role == "instance" else None
        entry = cleanup[role] = {"name": name, "status": "unresolved", "request_outcome": "unresolved"}
        try:
            _check_time(deadline)
            io.verify_absent(role, name, resource_id, deadline)
            _check_time(deadline)
            entry["status"] = "absent"
        except (Exception, KeyboardInterrupt) as exc:
            entry["reason"] = _failure(exc)
        finally:
            if role in ("instance", "workflow"):
                entry["dependencies_held"] = True
            checkpoint()
        # Absence at readback cannot exclude a late write. An empty Worker shell
        # cannot depend on the earlier Workers because its install never ran.
        if role in ("instance", "workflow"):
            return
    for resource in reversed(receipt["owned"]):
        role, name, resource_id = (resource[key] for key in ("role", "name", "id"))
        entry = cleanup[role] = {"id": resource_id, "status": "unresolved"}
        try:
            _check_time(deadline)
            io.assert_exclusive(deadline)
            if role == "instance":
                # Acknowledgement bound ownership. Read the exact identity again before deleting.
                target = scope.instance_path
                io.verify_owned("workflow", scope.workflow_name, scope.workflow_id, deadline)
                io.verify_instance(scope, deadline)
                terminal = _instance_status(io, scope, deadline)
                if terminal not in _TERMINAL:
                    settle = min(deadline, time.monotonic() + 60)
                    _check_time(settle)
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
                _check_time(deadline)
                result = _response_result(io.request("DELETE", target, None, deadline))
                _require(result.get("instanceId") == resource_id, "deletion_echo_mismatch")
                io.verify_absent(role, name, resource_id, deadline)
            else:
                io.verify_owned(role, name, resource_id, deadline)
                target = f"/workflows/{name}" if role == "workflow" else f"/workers/workers/{resource_id}"
                _check_time(deadline)
                io.request("DELETE", target, None, deadline)
                io.verify_absent(role, name, resource_id, deadline)
            _check_time(deadline)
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

    owned = []
    receipt = {
        "names": dict(names), "owned": owned, "cleanup": {},
        "strict_direct_verdict": "unresolved", "observed_instance_verdict": "unresolved",
    }
    scope = None
    strict_match = observed_match = False

    def checkpoint():
        try:
            _persist(directory / "operator.json", receipt)
        except OSError:
            receipt["receipt_write_failed"] = True
            raise

    def guard(deadline):
        _require(not stopped(), "stopped")
        _check_time(deadline)
        io.assert_exclusive(deadline)
        _check_time(deadline)

    def before_request(operation, deadline):
        receipt["pending"] = operation
        try:
            checkpoint()
            guard(deadline)
            if operation == "instance":
                io.verify_revenue_stop(deadline)
                receipt["revenue_stop_before_create"] = "unchanged"
            _require(not stopped(), "stopped")
            _check_time(deadline)
        except BaseException:
            # The intent may have reached disk, but this process never called the adapter.
            receipt["request_not_sent"] = receipt.pop("pending")
            raise

    def own(role, resource_id):
        _require(_identifier(resource_id) and all(
            row["id"] != resource_id for row in owned
        ), "ownership_unverified")
        owned.append({"role": role, "name": names[role], "id": resource_id})
        receipt.pop("pending")
        checkpoint()

    try:
        deadline = time.monotonic() + provision_seconds
        guard(deadline)
        io.preflight(names, deadline)
        workers = {}
        for role in PROVISION_ORDER:
            name = names[role]
            before_request(role, deadline)
            try:
                raw = io.request("POST", "/workers/workers", {
                    "name": name, "subdomain": {"enabled": False, "previews_enabled": False},
                }, deadline)
            except RequestNotSent:
                receipt["request_not_sent"] = receipt.pop("pending")
                raise
            worker = _response_result(raw)
            _require(worker.get("name") == name and worker.get("id") != name, "ownership_unverified")
            own(role, worker.get("id"))
            guard(deadline)
            if role == "caller":
                before_request("caller_activation", deadline)
            try:
                pin = io.install(role, name, worker["id"], deadline)
            except CallerInstallRefused:
                if role == "caller":
                    receipt.pop("pending")
                    receipt["caller_install_outcome"] = "refused"
                raise
            _require(_identifier(pin), "invalid_worker_pin")
            if role == "caller":
                receipt.pop("pending")
            workers[role] = {"id": worker["id"], "name": name, "version_id": pin}
        before_request("workflow_write", deadline)
        try:
            workflow_id, version_id = io.create_workflow(names, workers, deadline)
        except RequestNotSent:
            receipt["request_not_sent"] = receipt.pop("pending")
            raise
        except WorkflowWriteRefused:
            receipt.pop("pending")
            raise
        own("workflow", workflow_id)
        _require(_identifier(version_id), "invalid_workflow_pin")
        scope = ProbeReadScope(workflow_id, names["workflow"], names["instance"], version_id)
        receipt["workers"] = workers
        receipt["workflow_version_id"] = version_id
        guard(deadline)
        deployments = io.verify_before_create(scope, workers, deadline)
        _require(set(deployments) == set(PROVISION_ORDER)
                 and all(_identifier(value) for value in deployments.values()), "deployment_pins_unverified")
        receipt["deployments"] = deployments
        collector = collector_factory(
            account_id=account_id, scope=scope, workers=workers, bearer_env=bearer_env,
            directory=directory / "evidence", stopped=stopped,
        )
        observation = collector.observe_workflow_version_before_create(deadline)
        _require("pre_create" in observation, observation.get("pre_create_failure", "workflow_version_unverified"))
        before_request("instance", deadline)
        created_at, utc_ms = time.monotonic(), time.time_ns() // 1_000_000
        create_deadline = min(deadline, created_at + 60)
        try:
            create = io.request("POST", f"/workflows/{scope.workflow_name}/instances",
                                {"instance_id": scope.instance_id}, create_deadline)
        except RequestNotSent:
            receipt["request_not_sent"] = receipt.pop("pending")
            raise
        _require(_match_instance(_response_result(create), scope), "create_identity_unverified")
        own("instance", scope.instance_id)
        _check_time(create_deadline)
        evidence = collector.collect_instance(create, created_at=created_at, created_at_utc_ms=utc_ms)
        deadline = collector.evidence_deadline
        if deadline is None:
            raise ReadFailure(evidence.get("collection_failure", {}).get("status", "completion_unverified"))
        guard(deadline)
        io.verify_instance(scope, deadline)
        # The established persisted-trace procedure supplies sanitized provenance.
        # Reserve ten seconds each for the singleton snapshot, role readers, and revenue STOP read.
        trace_deadline = deadline - 60
        try:
            _check_time(trace_deadline)
            trace = io.collect_trace(
                scope, workers, utc_ms, evidence["instance_terminal"]["observed_at_utc_ms"], trace_deadline,
            )
            _check_time(trace_deadline)
        except ReadFailure as exc:
            if exc.status in ("stopped", "authorization_denied", "authorization_unverified"):
                raise
            trace = {"status": "unresolved", "reason": exc.status}
        receipt["trace"] = trace
        checkpoint()
        guard(deadline)
        observation = collector.observe_workflow_version_after_completion()
        _require(observation.get("post_completion_failure") != "authorization_denied", "authorization_denied")
        evidence = collector.recheck_versions()
        guard(deadline)
        versions = evidence["active_version_rechecks"]
        _require(all(check["status"] != "authorization_denied" for check in versions.values()),
                 "authorization_denied")
        io.verify_revenue_stop(deadline)
        _check_time(deadline)
        receipt["revenue_stop_after_evidence"] = "unchanged"
        workflow = versions["workflow"]
        # The collector binds both output reads to the owned instance and exact step.
        common_match = (
            observation["status"] == "matched"
            and _match_instance(evidence.get("create_response_echoes", {}), scope)
            and observation["terminal_instance"]["response_echoes"].get("versionId") == scope.workflow_version_id
            and all(versions[role]["status"] == "exact"
                    and versions[role]["version_id"] == workers[role]["version_id"]
                    and versions[role]["source"]["percentage"] == 100
                    and versions[role]["source"]["deployment_id"] == deployments[role]
                    for role in PROVISION_ORDER)
            and evidence.get("instance_output_preview", {}).get("typed_match") == "exact"
            and evidence.get("full_step_output", {}).get("status") == "exact"
            and _exact_output(evidence["full_step_output"].get("typed_output"))
            and "full_step_read_conflict" not in evidence
            and "collection_failure" not in evidence
            and trace.get("status") == "exact"
            and all(type(trace.get(key)) is int and trace[key] == count for key, count in (
                ("caller_roots", 1), ("dispatch_roots", 1), ("stand_in_operations", 0),
            ))
        )
        strict_match = (
            common_match and workflow["status"] == "exact"
            and evidence.get("output_and_versions_match") is True
        )
        observed_match = common_match and (
            strict_match or (workflow["status"] == "read_failed"
                             and workflow.get("source", {}).get("active_pointer") == "omitted")
        )
    except (Exception, KeyboardInterrupt) as exc:
        receipt["failure"] = _failure(exc)
    finally:
        cleanup_deadline = time.monotonic() + cleanup_seconds
        try:
            checkpoint()
        except OSError:
            pass  # checkpoint recorded the write failure
        finally:
            _teardown(io, receipt, scope, cleanup_deadline, directory)
    receipt["disposal_verified"] = (
        "pending" not in receipt and len(receipt["cleanup"]) == len(roles)
        and all(row["status"] == "absent" for row in receipt["cleanup"].values())
    )
    can_qualify = (
        receipt["disposal_verified"] and observed_match and "failure" not in receipt
        and not receipt.get("receipt_write_failed") and not stopped()
    )
    if can_qualify:
        try:
            _check_time(cleanup_deadline)
            io.verify_revenue_stop(cleanup_deadline)
            _check_time(cleanup_deadline)
            _require(not stopped(), "stopped")
        except (Exception, KeyboardInterrupt) as exc:
            receipt["failure"] = _failure(exc)
            receipt["revenue_stop_after_teardown"] = "unresolved"
            can_qualify = False
        else:
            receipt["revenue_stop_after_teardown"] = "unchanged"

    final = dict(receipt)
    if can_qualify:
        final["observed_instance_verdict"] = "qualified"
        final["observed_instance_version"] = receipt["workflow_version_id"]
    if can_qualify and strict_match:
        final["strict_direct_verdict"] = "qualified"
    try:
        _persist(directory / "operator.json", final)
    except OSError:
        receipt["receipt_write_failed"] = True
        try:
            _persist(directory / "recovery.json", receipt)
        except OSError:
            pass
        return receipt
    return final
