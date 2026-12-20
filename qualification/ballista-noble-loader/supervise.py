"""Root-owned verified inputs, exact transient-unit supervision and bounded readback."""
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import signal
import subprocess
import sys
import time

import pins
from prepare import file_pin, require, verify_materials
from rootfs import materialize
import package_image

STAGE = Path(__file__).resolve().parent
ENV = {"PATH": "/usr/sbin:/usr/bin:/bin", "LC_ALL": "C", "HOME": "/nonexistent"}
SYSTEMCTL = "/usr/bin/systemctl"
EXPECTED = ("cgroup_socket_pass", "namespace_socket_pass", "fd_controls_pass", "isolation_pass",
            "loader_pass", "self_check_pass", "final_network_pass")


def ctl(*args):
    return subprocess.run([SYSTEMCTL, *args], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, env=ENV, cwd="/", timeout=7, check=False)

def require_owned_name(stage, unit):
    require(pins.unit_for(stage) == unit and unit is not None, "SUPERVISOR_IDENTITY")


def status(unit):
    result = ctl("show", unit, "--property=LoadState,ActiveState,MainPID,ControlGroup", "--no-pager")
    if result.returncode not in (0, 1, 3, 4):
        return {}
    return dict(line.split("=", 1) for line in result.stdout.decode("ascii").splitlines() if "=" in line)


def clear(unit):
    cg = Path("/sys/fs/cgroup/system.slice") / unit
    state = status(unit)
    if state.get("LoadState") not in ("loaded", "not-found"):
        return False
    if state.get("ActiveState") not in ("inactive", "failed") or state.get("MainPID") != "0" or cg.exists():
        ctl("stop", unit)
    state = status(unit)
    holders = (cg / "cgroup.events").read_text().splitlines() if cg.exists() else []
    empty = "populated 0" in holders if cg.exists() else True
    return bool(state.get("LoadState") in ("loaded", "not-found") and
                state.get("ActiveState") in ("inactive", "failed") and state.get("MainPID") == "0" and
                state.get("ControlGroup", "") in ("", "/system.slice/" + unit) and empty)


def run_unit(unit, root, derived):
    args = ["/usr/bin/systemd-run", "--quiet", "--wait", "--pipe", "--unit=" + unit, "--slice=system.slice",
            "-p", "MemoryMax=1G", "-p", "TasksMax=64", "-p", "CPUQuota=100%", "-p", "RuntimeMaxSec=120s",
            "-p", "TimeoutStopSec=5s", "-p", "KillMode=control-group", "-p", "NoNewPrivileges=yes",
            "-p", "SystemCallArchitectures=native", "-p", "RestrictAddressFamilies=AF_UNIX",
            "--", "/usr/bin/env", "-i", "PATH=/usr/sbin:/usr/bin:/bin", "LC_ALL=C", "HOME=/nonexistent",
            "/usr/bin/python3", "-B", str(STAGE / "unit.py"), str(root), str(STAGE), "image" if derived else "bare"]
    out = bytearray()
    started = time.monotonic()
    code = None
    failure = None
    with subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, env=ENV, cwd="/", close_fds=True) as proc:
        try:
            deadline = started + 130
            with selectors.DefaultSelector() as sel:
                sel.register(proc.stdout, selectors.EVENT_READ)
                while True:
                    remaining = deadline - time.monotonic()
                    require(remaining > 0 and sel.select(remaining), "HOST_TIMEOUT")
                    b = os.read(proc.stdout.fileno(), 4096)
                    if not b:
                        break
                    out.extend(b)
                    require(len(out) <= 8192, "GUEST_OUTPUT_LIMIT")
            code = proc.wait(timeout=max(0.1, deadline - time.monotonic()))
        except Exception as exc:
            failure = str(exc) if type(exc) is ValueError else "UNIT_WAIT_FAILED"
            proc.kill()  # Only the caller. clear() independently stops the service.
            proc.wait(timeout=5)
    # Export fixed marker names only. Unexpected output fails rather than being uploaded.
    lines = out.decode("ascii", errors="replace").splitlines()
    seen = [s for s in lines if s in EXPECTED]
    failed = [s for s in lines if s in ("failed_cgroup_socket", "failed_namespace_socket", "failed_isolation", "failed_loader",
                                       "failed_self_check", "failed_final_network")]
    if len(seen) + len(failed) != len(lines) or seen != list(EXPECTED[:len(seen)]) or len(failed) > 1:
        failure = "UNEXPECTED_GUEST_OUTPUT"
    return code, seen, failed, failure, round(time.monotonic() - started, 3)


def main(unit, head, derived=False):
    result = {"status": "fail", "head": head, "unit": unit, "noble_manifest": pins.MANIFEST[1],
              "elf_sha256": pins.ELF[1], "started": False, "teardown": "not_needed"}
    may_own = False
    unit_entered = False
    try:
        require_owned_name(STAGE, unit)
        require(os.geteuid() == 0 and re.fullmatch(r"[0-9a-f]{40}", head), "SUPERVISOR_IDENTITY")
        require(STAGE.parent == Path("/var/tmp") and STAGE.name.startswith("axon-noble.") and
                STAGE.stat().st_uid == 0 and STAGE.stat().st_mode & 0o077 == 0, "PRIVATE_STAGING")
        for name in ("unit.py", "namespace.sh", "smoke-guest.sh", "self-check.json", "pins.py"):
            f = STAGE / name
            require(not f.is_symlink() and f.stat().st_uid == 0 and f.stat().st_mode & 0o022 == 0,
                    "CONTROL_NOT_ROOT_OWNED")
        require(os.uname().sysname == "Linux" and os.uname().machine == "x86_64", "NATIVE_LINUX_X64")
        require(shutil.disk_usage(STAGE).free >= 3 * 1024 * pins.MIB, "ROOTFS_SCRATCH_FLOOR")
        verify_materials(STAGE)
        root = STAGE / "root"
        if derived:
            base = json.loads((STAGE / "manifest.json").read_bytes())["layers"][0]
            layout = STAGE / "oci"
            receipt = package_image.verify(layout, base)
            materialize(package_image.blob_path(layout, base), root)
            package_image.place_elf(layout, root, receipt)
            result["derived_manifest"] = receipt["manifest"]["digest"]
        else:
            file_pin(STAGE / "elf/axon-ballista-spike", pins.ELF)
            materialize(STAGE / "layer.tar.gz", root)
        lock = json.loads((STAGE / "noble-library-lock.json").read_bytes())
        require(lock["manifest"] == "sha256:" + pins.MANIFEST[1], "WRONG_LIBRARY_LOCK")
        for item in lock["resolved_libraries"].values():
            file_pin(root / item["canonical_path"].lstrip("/"), (item["size"], item["digest"][7:]))
        require(status(unit).get("LoadState") == "not-found" and
                not ((Path("/sys/fs/cgroup/system.slice") / unit).exists()), "UNIT_OWNERSHIP")
        may_own = True
        result["started"] = True
        code, markers, failed, error, elapsed = run_unit(unit, root, derived)
        unit_entered = "cgroup_socket_pass" in markers or "failed_cgroup_socket" in failed
        result.update(exit_status=code, gates=markers, stopped_at=failed, elapsed_seconds=elapsed)
        require(error is None, error or "UNIT_FAILURE")
        require(code == 0 and markers == list(EXPECTED) and not failed, "SMOKE_FAILED")
        result["status"] = "pass"
    except Exception as exc:
        result["code"] = str(exc) if type(exc) is ValueError and re.fullmatch(r"[A-Z_]{3,45}", str(exc)) else "SUPERVISOR_FAILED"
    finally:
        if may_own:
            try:
                cleared = clear(unit)
                # No entry observation can mean a killed client with ambiguous registration.
                # Still try exact-ID stop, but do not authorize scratch deletion on absence alone.
                result["teardown"] = "verified" if cleared and unit_entered else "unverified"
            except Exception:
                result["teardown"] = "unverified"
            if result["teardown"] != "verified":
                result["status"] = "fail"
                result["code"] = "TEARDOWN_UNVERIFIED"
        print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "pass" else 1


def interrupted(_sig, _frame):
    raise ValueError("SUPERVISOR_SIGNAL")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    require(sys.argv[3:] in ([], ["image"]), "SUPERVISOR_ARGS")
    sys.exit(main(sys.argv[1], sys.argv[2], len(sys.argv) == 4))
