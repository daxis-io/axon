"""Supervise a single synthetic query in the prepared Linux PID/network namespace."""
from dataclasses import asdict
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import resource
import signal
import socket
import subprocess
import sys
from threading import Thread
import time
from urllib.parse import urlsplit

from operator_relay import clock
from relay_gate import Denied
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


def ports(count):
    sockets = [socket.socket() for _ in range(count)]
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


def held_requests(events):
    held = [e for e in events if e["event"] == "gate-held"]
    assert not any(e["event"] in {"gate-expired", "gate-open", "range-returned", "leaf-terminal"}
                   for e in events), "scan_not_held"
    if len(held) < 2:
        return None
    assert len(held) == 2 and {e["executor"] for e in held} == {"ax-e1", "ax-e2"}
    holds = {e["executor"]: e["request_sha256"] for e in held}
    assert len(set(holds.values())) == 2 and all(re.fullmatch(r"[0-9a-f]{64}", h) for h in holds.values())
    return holds


def drain_parallel(processes, fail):
    """Use one grace period and one reap period for all width-two processes."""
    def request_stop(name, proc):
        if proc.poll() is None:
            proc.send_signal(signal.SIGUSR2 if name.startswith("worker") else signal.SIGTERM)

    deadline = time.monotonic() + 4
    ordered = {n: p for n, p in processes.items() if n != "scheduler"}
    for name, proc in ordered.items():
        request_stop(name, proc)
    if (scheduler := processes.get("scheduler")) is not None:
        # Executors can report shutdown to the scheduler. Reserve one second for its own stop.
        for name, proc in ordered.items():
            if name.startswith("executor-"):
                try:
                    proc.wait(timeout=max(0, deadline - 1 - time.monotonic()))
                except subprocess.TimeoutExpired:
                    pass  # The shared grace check below still owns the terminal verdict.
        request_stop("scheduler", scheduler)
        ordered["scheduler"] = scheduler
    for name, proc in ordered.items():
        try:
            proc.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            fail.append({"phase": "drain", "kind": name})
    pending = {name: proc for name, proc in ordered.items() if proc.poll() is None}
    for proc in pending.values():
        proc.kill()
    deadline = time.monotonic() + 2
    for name, proc in pending.items():
        try:
            proc.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            fail.append({"phase": "drain", "kind": f"{name}_unreaped"})


def main(work, report, head, *, noble_root=None, sidecar_uid=None, sidecar_gid=None, assets=None, width=1):
    assert width == 1 or (width == 2 and noble_root is not None)
    wide = width == 2
    ids = ("ax-e1", "ax-e2") if wide else ("ax-e1",)

    def lane_name(role, executor):
        return f"{role}-{executor}" if wide else role

    here = Path(__file__).resolve().parent
    work = work.resolve()
    gens = {e: work / lane_name("generation", e) for e in ids}
    for gen in gens.values():
        gen.mkdir(mode=0o700)
    if noble_root is None:
        (work / "executor").mkdir(mode=0o700)
    assets = assets or work
    elf = assets / "axon-ballista-spike"
    if noble_root is not None:
        from noble_profile import identities, native_args, native_error_codes, verify_self_check

        for gen in gens.values():
            os.chown(gen, sidecar_uid, sidecar_gid)
    setup = here / "setup"
    processes = {}
    worker_threads = {}
    worker_rows = []
    relay_paths = {e: work / (lane_name("relay", e) + ".log") for e in ids}
    fail = []
    phase = "launch"
    stage = "self_check"
    failure_exits = {}
    result = {}
    resource.setrlimit(resource.RLIMIT_FSIZE, (16 * 2**20, 16 * 2**20))

    def spawn(name, *args, worker=False, env=None):
        if noble_root is not None:
            if name in {"self_check", "scheduler", "executor", "query"} or name.startswith("executor-"):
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

    def observe_worker(proc, executor):
        for line in proc.stdout:
            stamp = clock()
            if len(worker_rows) >= 64 or len(line) > 4096:
                return
            data = json.loads(line)
            data = dict(data, observer=asdict(stamp))
            if wide:
                data["executor"] = executor
            worker_rows.append(data)

    def relay_rows(executor, *, partial=False):
        events = rows(relay_paths[executor], complete_lines_only=partial)
        return [dict(e, executor=executor) for e in events] if wide else events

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
        bridges = {}
        for executor, gen in gens.items():
            stage = lane_name("worker_ready", executor)
            proc = spawn(lane_name("worker", executor), "node",
                         here.parent / "offline-width-one-worker-bridge/launch.mjs",
                         assets / "tools", setup, assets / "worker.zip", gen, worker=True)
            thread = worker_threads[executor] = Thread(
                target=observe_worker, args=(proc, executor), daemon=True)
            thread.start()
            bridges[executor] = wait_for(lambda: next((e for e in worker_rows if e["event"] == "ready"
                                                       and e.get("executor", executor) == executor), None))
        urls = {e: urlsplit(ready["url"]) for e, ready in bridges.items()}
        assert all(u.scheme == "http" and u.hostname == "127.0.0.1" and u.path == "/scan"
                   for u in urls.values())
        assert len({u.port for u in urls.values()}) == width
        stage = "scheduler_ready"
        scheduler, = ports(1)
        scheduler_env = dict(os.environ, RUST_LOG="info,ballista_scheduler::state::task_manager=trace")
        spawn("scheduler", elf, "scheduler", str(scheduler), env=scheduler_env)
        wait_for(lambda: api(scheduler, "/api/version"))
        relays = {}
        expiry = str(time.time_ns() // 1_000_000 + 40000)
        for executor, gen in gens.items():
            stage = lane_name("relay_ready", executor)
            spawn(lane_name("relay", executor), sys.executable, "-B", here / "operator_relay.py",
                  gen, setup / "bindings.json", work / "scheduler.log", str(scheduler),
                  str(urls[executor].port), expiry, "5",
                  *(("--executor", executor) if wide else ()))
            relays[executor] = wait_for(lambda: next((e for e in relay_rows(executor)
                                                      if e["event"] == "relay_ready"), None))
        assert len({r["port"] for r in relays.values()}) == width
        stage = "executor_registration"
        native_ports = ports(2 * width)
        log_paths = {}
        for executor, flight, grpc in zip(ids, native_ports[::2], native_ports[1::2]):
            name = lane_name("executor", executor)
            log_paths[executor] = work / (name + ".log")
            spawn(name, elf, "executor", str(scheduler), executor, str(flight), str(grpc),
                  str(relays[executor]["port"]), work / name, setup / "bindings.json",
                  env=dict(os.environ, RUST_LOG="info,ballista_executor=debug"))

        def registered():
            entries = api(scheduler, "/api/executors")
            seen = [(e["id"], e["specification"]["vcores"]) for e in entries]
            assert len(set(seen)) == len(seen) and set(seen) <= {(e, 1) for e in ids}
            return len(seen) == width

        wait_for(registered)
        assert api(scheduler, "/api/jobs") == []
        peers = tuple(name for name, proc in processes.items() if proc.poll() is None)
        assert len(peers) == 1 + 3 * width and "scheduler" in peers
        namespace = own_clock(*peers)
        phase = "query"
        client = spawn("query", elf, "client", str(scheduler))
        if wide:
            holds = wait_for(lambda: held_requests(list(worker_rows)), timeout=4)
            for executor, digest in holds.items():
                (gens[executor] / f"release-{digest}").touch(exist_ok=False)
        assert client.wait(timeout=24) == 0
        phase = "acceptance"
        assert own_clock(*peers) == namespace
        final_stamp = clock()
        checkpoints = {e: value["checkpoint"] for e, value in relays.items()}
        for e, checkpoint in checkpoints.items():
            offsets = (checkpoint["wall_ns"] - checkpoint["after_ns"],
                       checkpoint["wall_ns"] - checkpoint["before_ns"])
            lo, hi = final_stamp.offset()
            assert max(hi - offsets[0], offsets[1] - lo) <= relays[e]["uncertainty_ms"] * 1_000_000
        jid = one(api(scheduler, "/api/jobs"))["job_id"]
        expected = json.loads((setup / "Expected.json").read_bytes())
        native = {e: rows(path) for e, path in log_paths.items()}
        logs = {e: path.read_text() for e, path in log_paths.items()}
        result = verify(expected, api(scheduler, f"/api/job/{jid}"),
                        api(scheduler, f"/api/job/{jid}/stages"),
                        one([r for r in rows(work / "query.log") if "rows" in r]),
                        [row for e in ids for row in relay_rows(e)], worker_rows,
                        native if wide else native["ax-e1"], logs if wide else logs["ax-e1"],
                        json.loads((setup / "bindings.json").read_bytes()),
                        executors=ids if wide else None)
        result["clock"] = {"namespaces": namespace,
                           "checkpoint": checkpoints if wide else checkpoints["ax-e1"],
                           "finish": asdict(final_stamp)}
        result["worker_runtime"] = bridges if wide else bridges["ax-e1"]
        if noble_root is not None:
            root_receipt = json.loads((report / "native-root.json").read_bytes())
            result["native_root_roles"] = identities(root_receipt["root_identity"], work,
                                                      [lane_name("executor", e) for e in ids])
    except Exception as error:
        if noble_root is not None:
            failure_exits = {name: proc.poll() for name, proc in processes.items()}
            if phase == "launch":
                phase = stage
        fail.append({"phase": phase, "kind": str(error) if type(error) is Denied else type(error).__name__})
    finally:
        for gen in gens.values():
            (gen / "STOP").touch()
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        ordered = dict(reversed(list(processes.items())))
        if wide:
            drain_parallel(ordered, fail)
        else:
            for name, proc in ordered.items():
                if proc.poll() is None:
                    proc.send_signal(signal.SIGUSR2 if name.startswith("worker") else signal.SIGTERM)
                try:
                    proc.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    fail.append({"phase": "drain", "kind": name})
                    proc.kill()
                    proc.wait(timeout=2)
        deadline = time.monotonic() + 2
        for executor, thread in worker_threads.items():
            thread.join(timeout=max(0, deadline - time.monotonic()) if wide else 2)
            if thread.is_alive() or not any(e["event"] == "closed" and e.get("executor", executor) == executor
                                            for e in worker_rows):
                fail.append({"phase": "drain", "kind": "worker_close_missing"})
        # These structured events contain no environment, binding credentials or raw bodies.
        receipt = {"head": head}
        if wide:
            receipt["width"] = width
        if noble_root is not None:
            receipt.update(query_gates_passed=not fail, failure_exit_codes=failure_exits,
                           native_error_codes=native_error_codes(work, [lane_name("executor", e)
                                                                        for e in ids]) if fail else {})
        else:
            receipt["status"] = "fail" if fail else "pass"
        receipt["failures"] = fail
        if noble_root is None or not fail:
            receipt["result"] = result
        elif wide and "peer_edges" in result:
            receipt["peer_edges"] = result["peer_edges"]
        receipt["worker_events"] = worker_rows
        receipt["relay_events"] = [row for e in ids if relay_paths[e].is_file()
                                   for row in relay_rows(e, partial=noble_root is not None and bool(fail))]
        receipt["exits"] = {n: p.returncode for n, p in processes.items()}
        (report / "joined.json").write_text(json.dumps(receipt, indent=2) + "\n")
    return bool(fail)


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]))
