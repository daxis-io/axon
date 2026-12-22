"""Supervise a single synthetic query in the prepared Linux PID/network namespace."""
from dataclasses import asdict
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import resource
import signal
import socket
import subprocess
import sys
from threading import Thread
import time
from urllib.parse import urlsplit

from operator_relay import clock
from verify import one, verify


def rows(path, *, complete_lines_only=False):
    log = path.read_text()
    if complete_lines_only:
        # A terminated relay can leave a partial final write.
        log = log[:log.rfind("\n") + 1]
    return [json.loads(line) for line in log.splitlines() if line.startswith("{")]


def wait_for(fn, timeout=8):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        try:
            if value := fn():
                return value
        except (OSError, json.JSONDecodeError):
            pass
        time.sleep(0.02)
    raise TimeoutError


def ports():
    sockets = [socket.socket() for _ in range(3)]
    try:
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()


def api(port, path):
    conn = HTTPConnection("127.0.0.1", port, timeout=0.5)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        assert response.status == 200
        raw = response.read(1048577)
        assert len(raw) <= 1048576
        return json.loads(raw)
    finally:
        conn.close()


def main(work, report, head, *, noble_root=None, sidecar_uid=None, sidecar_gid=None, assets=None):
    here = Path(__file__).resolve().parent
    work = work.resolve()
    gen = work / "generation"
    gen.mkdir(mode=0o700)
    if noble_root is None:
        (work / "executor").mkdir(mode=0o700)
    assets = assets or work
    elf = assets / "axon-ballista-spike"
    if noble_root is not None:
        from noble_profile import identities, native_args, native_error_codes, verify_self_check

        os.chown(gen, sidecar_uid, sidecar_gid)
    setup = here / "setup"
    scheduler, flight, grpc = ports()
    processes = {}
    worker_thread = None
    worker_rows = []
    fail = []
    phase = "launch"
    stage = "self_check"
    failure_exits = {}
    result = {}
    resource.setrlimit(resource.RLIMIT_FSIZE, (16 * 2**20, 16 * 2**20))

    def spawn(name, *args, worker=False, env=None):
        if noble_root is not None:
            if name in {"self_check", "scheduler", "executor", "query"}:
                args = native_args(noble_root, args[1:])
                env = dict(env or os.environ, HOME="/", TMPDIR="/tmp", PATH="/usr/bin:/bin")
            else:
                args = ("/usr/bin/setpriv", "--reuid", str(sidecar_uid), "--regid", str(sidecar_gid),
                        "--clear-groups", "--bounding-set=-all", "--inh-caps=-all",
                        "--ambient-caps=-all", "--no-new-privs", *args)
        if worker:
            proc = subprocess.Popen(args, cwd=work, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=env)
        else:
            with (work / f"{name}.log").open("xb") as out:
                if noble_root is not None and name == "scheduler":
                    os.fchown(out.fileno(), 0, sidecar_gid)
                    os.fchmod(out.fileno(), 0o640)
                proc = subprocess.Popen(args, cwd=work, stdout=out, stderr=subprocess.STDOUT, env=env)
        processes[name] = proc
        return proc

    def observe_worker(proc):
        for line in proc.stdout:
            stamp = clock()
            if len(worker_rows) >= 64 or len(line) > 4096:
                return
            data = json.loads(line)
            worker_rows.append(dict(data, observer=asdict(stamp)))

    def own_clock(*names):
        ident = (os.readlink("/proc/self/ns/time"), os.readlink("/proc/self/ns/net"))
        for name in names:
            p = Path(f"/proc/{processes[name].pid}/ns")
            assert (os.readlink(p / "time"), os.readlink(p / "net")) == ident
        return ident

    def interrupt(*_):
        raise TimeoutError

    signal.signal(signal.SIGTERM, interrupt)
    try:
        spawn("self_check", elf, "self-check").wait(timeout=10)
        assert processes["self_check"].returncode == 0
        if noble_root is not None:
            verify_self_check(work / "self_check.log")
        stage = "worker_ready"
        proc = spawn("worker", "node", here.parent / "offline-width-one-worker-bridge/launch.mjs",
                     assets / "tools", setup, assets / "worker.zip", gen, worker=True)
        worker_thread = Thread(target=observe_worker, args=(proc,), daemon=True)
        worker_thread.start()
        ready = wait_for(lambda: next((e for e in worker_rows if e["event"] == "ready"), None))
        bridge_url = urlsplit(ready["url"])
        assert bridge_url.scheme == "http" and bridge_url.hostname == "127.0.0.1" and bridge_url.path == "/scan"
        stage = "scheduler_ready"
        scheduler_env = dict(os.environ, RUST_LOG="info,ballista_scheduler::state::task_manager=trace")
        spawn("scheduler", elf, "scheduler", str(scheduler), env=scheduler_env)
        wait_for(lambda: api(scheduler, "/api/version"))
        stage = "relay_ready"
        spawn("relay", sys.executable, "-B", here / "operator_relay.py", gen, setup / "bindings.json",
              work / "scheduler.log", str(scheduler), str(bridge_url.port),
              str(time.time_ns() // 1_000_000 + 40000), "5")
        relay_path = work / "relay.log"
        relay_ready = wait_for(lambda: next((e for e in rows(relay_path) if e["event"] == "relay_ready"), None))
        stage = "executor_registration"
        spawn("executor", elf, "executor", str(scheduler), "ax-e1", str(flight), str(grpc),
              str(relay_ready["port"]), work / "executor", setup / "bindings.json",
              env=dict(os.environ, RUST_LOG="info,ballista_executor=debug"))
        executor = wait_for(lambda: api(scheduler, "/api/executors"))
        assert [(e["id"], e["specification"]["vcores"]) for e in executor] == [("ax-e1", 1)]
        assert api(scheduler, "/api/jobs") == []
        namespace = own_clock("scheduler", "executor", "worker", "relay")
        phase = "query"
        assert spawn("query", elf, "client", str(scheduler)).wait(timeout=24) == 0
        phase = "acceptance"
        assert own_clock("scheduler", "executor", "worker", "relay") == namespace
        final_stamp = clock()
        checkpoint = relay_ready["checkpoint"]
        offsets = (checkpoint["wall_ns"] - checkpoint["after_ns"], checkpoint["wall_ns"] - checkpoint["before_ns"])
        lo, hi = final_stamp.offset()
        assert max(hi - offsets[0], offsets[1] - lo) <= relay_ready["uncertainty_ms"] * 1_000_000
        jid = one(api(scheduler, "/api/jobs"))["job_id"]
        expected = json.loads((setup / "Expected.json").read_bytes())
        result = verify(expected, api(scheduler, f"/api/job/{jid}"),
                        api(scheduler, f"/api/job/{jid}/stages"),
                        one([r for r in rows(work / "query.log") if "rows" in r]),
                        rows(relay_path), worker_rows, rows(work / "executor.log"),
                        (work / "executor.log").read_text(), json.loads((setup / "bindings.json").read_bytes()))
        result["clock"] = {"namespaces": namespace, "checkpoint": checkpoint, "finish": asdict(final_stamp)}
        result["worker_runtime"] = ready
        if noble_root is not None:
            root_receipt = json.loads((report / "native-root.json").read_bytes())
            result["native_root_roles"] = identities(root_receipt["root_identity"], work)
    except Exception as error:
        if noble_root is not None:
            failure_exits = {name: proc.poll() for name, proc in processes.items()}
            if phase == "launch":
                phase = stage
        fail.append({"phase": phase, "kind": type(error).__name__})
    finally:
        (gen / "STOP").touch()
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for name, proc in reversed(list(processes.items())):
            if proc.poll() is None:
                proc.send_signal(signal.SIGUSR2 if name == "worker" else signal.SIGTERM)
            try:
                proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                fail.append({"phase": "drain", "kind": name})
                proc.kill()
                proc.wait(timeout=2)
        if worker_thread:
            worker_thread.join(timeout=2)
            if worker_thread.is_alive() or not any(e["event"] == "closed" for e in worker_rows):
                fail.append({"phase": "drain", "kind": "worker_close_missing"})
        # These structured events contain no environment, binding credentials or raw bodies.
        receipt = {"head": head}
        if noble_root is not None:
            receipt.update(query_gates_passed=not fail, failure_exit_codes=failure_exits,
                           native_error_codes=native_error_codes(work) if fail else {})
        else:
            receipt["status"] = "fail" if fail else "pass"
        receipt["failures"] = fail
        if noble_root is None or not fail:
            receipt["result"] = result
        relay_path = work / "relay.log"
        receipt["worker_events"] = worker_rows
        receipt["relay_events"] = (
            rows(relay_path, complete_lines_only=noble_root is not None and bool(fail))
            if relay_path.is_file() else []
        )
        receipt["exits"] = {n: p.returncode for n, p in processes.items()}
        (report / "joined.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return bool(fail)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]))
