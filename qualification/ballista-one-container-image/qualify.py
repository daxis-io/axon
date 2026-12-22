"""Exercise the default entrypoint with a synthetic peer on a Docker internal bridge."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException
import ipaddress
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
from threading import Barrier
import time

HERE = Path(__file__).resolve().parent
FIXTURE = HERE.parent / "ballista-width-one-bridge/setup"
IMAGE = "ballista-one-container:ci"
STUB = "python:3.13.5-slim-bookworm@sha256:a7cb177dc60dfa77b223192cd0d9e6ce1aac7cf9a569023d68e7c91b6371a718"
ELF_SHA = "881844a108b0148ce42f47b590462a7cd0676d73ea6deec5ff11a925945947fc"
NETWORK = "ballista-one-container-ci"
NOBLE_MANIFEST = "2140be0697550cece940bb3679675ceee34f44b5d750a6caee35f8ef904d31d1"


def docker(*args, timeout=30):
    return subprocess.check_output(["docker", *args], text=True, timeout=timeout).strip()


def inspect(name):
    return json.loads(docker("inspect", name))[0]


def ip(name):
    networks = inspect(name)["NetworkSettings"]["Networks"]
    assert list(networks) == [NETWORK], networks
    return networks[NETWORK]["IPAddress"]


def request(host, port, path, method="GET"):
    conn = HTTPConnection(host, port, timeout=1)
    try:
        conn.request(method, path)
        res = conn.getresponse()
        return res.status, json.loads(res.read())
    finally:
        conn.close()


def wait(fn, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if value := fn():
                return value
        except (OSError, HTTPException):
            pass
        time.sleep(0.025)
    raise AssertionError("condition timed out")


@contextmanager
def container(name, image, *, options=(), args=()):
    docker("run", "-d", "--pull=never", "--name", name, "--network", NETWORK,
           "--cap-drop=ALL", "--security-opt=no-new-privileges", *options, image, *args)
    try:
        yield name
    finally:
        if image == IMAGE:
            sys.stderr.write(docker("logs", name) + "\n")
        docker("rm", "-f", name)


def bind(source, dest):
    return ("--mount", f"type=bind,src={source},dst={dest},readonly")


def events(name):
    lines = [json.loads(line) for line in docker("logs", name).splitlines()]
    assert all(set(line) == {"event", "role", "reason", "elapsed_ms"} for line in lines)
    return lines


def marker(name, kind, role, reason=None):
    return next((e for e in events(name) if e["event"] == kind and e["role"] == role
                 and (reason is None or e["reason"] == reason)), None)


def processes(name):
    return {int(line.split()[0]): line.split()[1:] for line in
            docker("top", name, "-eo", "pid,args").splitlines()[1:]}


def report(case, **values):
    print(json.dumps({"case": case, **values}))


def milliseconds(started):
    return round((time.monotonic() - started) * 1000)


def role_pid(pids, role):
    pid, = [pid for pid, argv in pids.items()
            if argv[:2] == ["/opt/axon/bin/axon-ballista-spike", role]]
    return pid


def send_signal(pid, sig):
    subprocess.run(["sudo", "-n", "kill", "-" + sig, str(pid)], check=True, timeout=2)


def gone(pids):
    wait(lambda: all(not Path(f"/proc/{pid}").exists() for pid in pids), 2)


def stop(name, case, roles=("executor", "scheduler"), frozen=None, max_elapsed_ms=5000):
    pids = processes(name)
    for role in roles:
        role_pid(pids, role)
    if frozen:
        send_signal(role_pid(pids, frozen), "STOP")
    started = time.monotonic()
    docker("kill", "--signal=TERM", name)
    assert docker("wait", name, timeout=6) == "0"
    elapsed = milliseconds(started)
    assert elapsed < max_elapsed_ms, elapsed
    lines = events(name)
    ordered = []
    exits = {}
    kill_grace = None
    for role in roles:
        term, = [e for e in lines if (e["event"], e["role"], e["reason"]) == ("stop", role, "term")]
        exit_event, = [e for e in lines if (e["event"], e["role"]) == ("exited", role)]
        ordered.append(term)
        if role == frozen:
            kill, = [e for e in lines if (e["event"], e["role"], e["reason"]) == ("stop", role, "kill")]
            kill_grace = kill["elapsed_ms"] - term["elapsed_ms"]
            assert 950 <= kill_grace <= 1500 and exit_event["reason"] == "killed", lines
            ordered.append(kill)
        else:
            assert exit_event["reason"] in ("ok", "terminated"), exit_event
        ordered.append(exit_event)
        exits[role] = exit_event["reason"]
    supervisor, = [e for e in lines if (e["event"], e["role"], e["reason"]) == ("exit", "supervisor", "signal")]
    ordered.append(supervisor)
    positions = [lines.index(e) for e in ordered]
    assert positions == sorted(positions), lines
    gone(pids)
    report(case, elapsed_ms=elapsed, exits=exits, observed_pids_gone=len(pids), kill_grace_ms=kill_grace)


def adopted_orphan(name):
    pid = int(docker("exec", name, "sh", "-c", "sleep 60 </dev/null >/dev/null 2>&1 & echo $!"))
    status = wait(lambda: docker("exec", name, "cat", f"/proc/{pid}/status"), 2)
    assert "PPid:\t1" in status.splitlines()
    docker("exec", name, "sh", "-c", 'kill -TERM "$1"', "sh", str(pid))
    wait(lambda: docker("exec", name, "sh", "-c", 'test ! -e "/proc/$1" && echo gone || true',
                        "sh", str(pid)) == "gone", 2)
    report("adopted_orphan_reaped", adopted_ppid=1, pid=pid)


def hold_registration(api):
    started = time.monotonic()
    polls = 0
    while time.monotonic() - started < 1.1:
        assert api("/healthz") == (503, {"reason": "not_ready"})
        polls += 1
        time.sleep(0.04)
    assert api("/query", "POST")[0] == 503
    assert polls >= 10
    return milliseconds(started), polls


def listener_check(name, host):
    listeners = []
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        for line in docker("exec", name, "cat", table).splitlines()[1:]:
            columns = line.split()
            if columns[3] != "0A":
                continue
            raw_ip, raw_port = columns[1].split(":")
            addr = ipaddress.ip_address(b"".join(
                struct.pack("=I", int(raw_ip[i:i + 8], 16)) for i in range(0, len(raw_ip), 8)))
            listeners.append((addr, int(raw_port, 16)))
    external = [(str(addr), port) for addr, port in listeners if not addr.is_loopback]
    assert external == [("0.0.0.0", 8080)], external
    loopback = {port for addr, port in listeners if addr.is_loopback}
    ports = [15000, 15001, 15002, 15003]
    assert set(ports) <= loopback, listeners
    for port in ports:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                raise AssertionError(f"loopback port {port} reachable from host")
        except OSError:
            pass
    return external, ports


def cgroup_value(pid, file):
    cgroup = Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::")
    assert cgroup.startswith("/") and "\n" not in cgroup
    return subprocess.check_output(["sudo", "-n", "cat", f"/sys/fs/cgroup{cgroup}/{file}"],
                                   text=True, timeout=2).strip()


def query_memory(name, pid):
    charges = dict(line.split() for line in cgroup_value(pid, "memory.stat").splitlines())
    pids = processes(name)
    members = {"supervisor": pid, **{role: role_pid(pids, role)
                                    for role in ("scheduler", "executor", "client")}}
    pss = {}
    for role, member in members.items():
        result = subprocess.run(["sudo", "-n", "cat", f"/proc/{member}/smaps_rollup"],
                                capture_output=True, text=True, timeout=2)
        pss[role] = next((int(line.split()[1]) for line in result.stdout.splitlines()
                          if line.startswith("Pss:")), None) if result.returncode == 0 else None
    return {"warm_cache_cgroup_memory_stat_bytes": {key: int(charges[key]) for key in ("anon", "file")},
            "during_scan_pss_kib": pss}


def isolation(name, host):
    config = inspect(name)
    assert config["Path"] == "/opt/axon/bin/supervisor" and config["Args"] == []
    assert docker("exec", name, "id", "-u") == "65532"
    assert docker("exec", name, "id", "-g") == "65532"
    assert config["Config"]["ExposedPorts"] == {"8080/tcp": {}}
    assert not config["HostConfig"]["PortBindings"]
    assert not any((config["NetworkSettings"]["Ports"] or {}).values())
    assert docker("exec", name, "sha256sum", "/opt/axon/bin/axon-ballista-spike").split()[0] == ELF_SHA
    routes = docker("exec", name, "cat", "/proc/net/route").splitlines()[1:]
    assert all(line.split()[1] != "00000000" for line in routes), routes
    external, ports = listener_check(name, host)
    report("isolation", elf_sha256=ELF_SHA, uid=65532, non_loopback_listeners=external,
           blocked_ports=ports, tables=["tcp", "tcp6"])
    return config["State"]["Pid"]


def race_first_starts(host):
    barrier = Barrier(2, timeout=3)

    def post():
        conn = HTTPConnection(host, 8080, timeout=2)
        try:
            conn.connect()
            barrier.wait()
            conn.request("POST", "/query")
            res = conn.getresponse()
            return res.status, json.loads(res.read())
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        starts = [pool.submit(post) for _ in range(2)]
        answers = sorted(f.result(timeout=5) for f in starts)
    assert answers == [(202, {"status": "accepted"}), (409, {"reason": "already_started"})], answers
    return [status for status, _ in answers]


def terminal(api):
    status, result = api("/result")
    return (status, result) if status != 202 else None


def lose_owner(name, role, api, cached=None, interrupt=False):
    pids = processes(name)
    started = time.monotonic()
    send_signal(role_pid(pids, role), "KILL")
    if cached:
        retained = wait(lambda: marker(name, "degraded", role, "result_retained"), 2)
        assert api("/healthz")[0] == 503
        assert api("/query", "POST")[0] == 409
        assert api("/result") == cached
        if interrupt:
            stop(name, "term_during_result_window", roles=("executor",), max_elapsed_ms=1500)
            exited = marker(name, "exit", "supervisor", "signal")
            assert exited["elapsed_ms"] - retained["elapsed_ms"] < 1800
            gone(pids)
            return
        time.sleep(0.5)
        assert api("/result") == cached
    assert docker("wait", name, timeout=5) == "1"
    elapsed_ms = milliseconds(started)
    assert elapsed_ms < 5000 and (not cached or elapsed_ms >= 1900)
    assert marker(name, "exited", role, "signal")
    assert marker(name, "exit", role, "child_lost")
    gone(pids)
    report(f"{role}_death", elapsed_ms=elapsed_ms, reason="child_lost",
           observed_pids_gone=len(pids), cached_result_reads=2 if cached else 0)


def qualify_case(mode, scratch, fifo):
    stub_mode = {"slow": "slow", "query_deadline": "slow", "hang": "hang", "fail": "fail",
                 "executor_during_query": "hang", "scheduler_during_query": "hang",
                 "term_during_query": "hang"}.get(mode, "success")
    with container("ballista-stub", STUB, options=(
        "--network-alias", "axon-leaf.internal", "--user", "65532:65532",
        *bind(HERE / "stub.py", "/stub.py"), *bind(scratch / "ipc.json", "/ipc.json"),
    ), args=("python", "-Bu", "/stub.py", stub_mode, "/ipc.json")) as peer:
        peer_ip = ip(peer)
        state = lambda: request(peer_ip, 80, "/state")[1]
        wait(state, 8)
        options = ("--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,mode=1777,size=64m",
                   "--cpus=0.5", "--memory=4g")
        if mode in ("early", "term_during_startup"):
            options += bind(fifo, "/opt/axon/bindings.json")
        if mode == "slow":
            options += ("--env", "AXON_SCAN_URL=http://unused.invalid/scan",
                        "--env", "HTTP_PROXY=http://proxy.invalid:80", "--env", "NO_PROXY=")
        with container("ballista-runtime", IMAGE, options=options) as name:
            host = ip(name)
            api = lambda path, method="GET": request(host, 8080, path, method)
            if mode in ("early", "term_during_startup"):
                wait(lambda: marker(name, "started", "executor"), 58)
                hold_ms, polls = hold_registration(api)
                assert not marker(name, "ready", "supervisor")
                if mode == "term_during_startup":
                    stop(name, mode)
                    assert not marker(name, "ready", "supervisor")
                    return
                fd = wait(lambda: os.open(fifo, os.O_WRONLY | os.O_NONBLOCK), 5)
                with os.fdopen(fd, "wb") as stream:
                    stream.write((FIXTURE / "bindings.json").read_bytes())

            wait(lambda: api("/healthz")[0] == 200, 60)
            ready = marker(name, "ready", "supervisor")["elapsed_ms"]
            assert ready < 55_000
            if mode == "early":
                report("readiness_gate", ready_ms=ready, hold_ms=hold_ms, health_503_polls=polls)
                adopted_orphan(name)
                assert api("/healthz")[0] == 200
                stop(name, "frozen_executor_sigkill", frozen="executor")
                return

            if mode == "executor_idle":
                lose_owner(name, "executor", api)
                return

            if mode == "slow":
                pid = isolation(name, host)
            started = time.monotonic()
            if mode == "slow":
                statuses = race_first_starts(host)
                wait(lambda: 0 in state()["partitions"], 8)
                assert api("/result")[0] == 202
                memory = query_memory(name, pid)
                assert api("/result")[0] == 202
            else:
                assert api("/query", "POST")[0] == 202

            if mode in ("query_deadline", "executor_during_query", "scheduler_during_query", "term_during_query"):
                wait(lambda: state()["partitions"], 8)
                assert api("/result")[0] == 202
                if mode in ("executor_during_query", "scheduler_during_query"):
                    report(mode, scans_before_kill=len(state()["partitions"]), in_progress_status=202)
                    lose_owner(name, mode.removesuffix("_during_query"), api)
                    return
                if mode == "term_during_query":
                    stop(name, mode, roles=("client", "executor", "scheduler"))
                    reasons = [e["reason"] for e in events(name)
                               if (e["event"], e["role"]) == ("result", "client")]
                    assert reasons == ["shutdown"], reasons
                    report("query_shutdown_result", reasons=reasons)
                    return
                send_signal(role_pid(processes(name), "client"), "STOP")

            status, result = wait(lambda: terminal(api), 40)
            elapsed_ms = milliseconds(started)
            scans = state()
            assert not scans["secret_seen"], scans
            assert api("/result") == (status, result)
            assert api("/query", "POST")[0] == 409
            assert state() == scans
            if mode in ("slow", "term_during_result_window"):
                expected = json.loads((FIXTURE / "Expected.json").read_bytes())["output"]
                assert status == 200 and json.dumps(result, sort_keys=True) == json.dumps(expected, sort_keys=True)
                assert sorted(scans["partitions"]) == [0, 1], scans
                if mode == "term_during_result_window":
                    lose_owner(name, "scheduler", api, (status, result), interrupt=True)
                    return
                assert 5500 <= elapsed_ms < 11000, elapsed_ms
                assert sum((e["event"], e["role"]) == ("started", "client") for e in events(name)) == 1
                assert marker(name, "exited", "client", "ok")
                quota, period = map(int, cgroup_value(pid, "cpu.max").split())
                memory_limit = int(cgroup_value(pid, "memory.max"))
                assert quota * 2 == period and memory_limit == 4 * 1024**3
                report("slow_fixture_concurrent_starts", result=result, warm_cache_ready_ms=ready,
                       query_ms=elapsed_ms, **memory, memory_limit_bytes=memory_limit, cpus=quota / period,
                       start_statuses=statuses, clients_started=1, scans=scans["partitions"],
                       reread_scans=0, secret_seen=False, scan_url_override_ignored=True, proxy_ignored=True)
                lose_owner(name, "scheduler", api, (status, result))
                return

            code, reason, min_ms, max_ms = {
                "fail": (502, "scan_failed", 0, 6000),
                "hang": (504, "scan_deadline", 10_000, 14_000),
                "query_deadline": (504, "query_deadline", 34_000, 39_000),
            }[mode]
            assert (status, result) == (code, {"reason": reason}), (status, result)
            assert min_ms <= elapsed_ms < max_ms, elapsed_ms
            if mode == "query_deadline":
                assert sorted(scans["partitions"]) == [0, 1], scans
                wait(lambda: marker(name, "exited", "client", "killed"), 2)
            else:
                assert len(scans["partitions"]) == 1, scans
            report(mode, status=status, reason=reason, query_ms=elapsed_ms, scans=len(scans["partitions"]))
            stop(name, "sigterm_after_" + mode)


def main(scratch):
    docker("pull", "--platform", "linux/amd64", STUB, timeout=120)
    image = inspect(IMAGE)
    blobs = scratch / "noble/blobs/sha256"
    manifest = json.loads((blobs / NOBLE_MANIFEST).read_bytes())
    base_config = json.loads((blobs / manifest["config"]["digest"][7:]).read_bytes())
    layers = image["RootFS"]["Layers"]
    assert len(layers) == 3 and layers[:2] == base_config["rootfs"]["diff_ids"]
    print(json.dumps({"case": "image", "id": image["Id"], "image_size_bytes": image["Size"],
                      "sealed_base": "sha256:" + NOBLE_MANIFEST, "layer_diff_ids": layers}))
    docker("network", "create", "--internal", NETWORK)
    try:
        network = json.loads(docker("network", "inspect", NETWORK))[0]
        assert network["Internal"] and network["Driver"] == "bridge" and not network["EnableIPv6"]
        fifo = scratch / "hold-bindings"
        os.mkfifo(fifo)
        fifo.chmod(0o666)
        for mode in ("early", "slow", "fail", "hang", "query_deadline", "term_during_startup",
                     "term_during_query", "term_during_result_window", "executor_idle",
                     "executor_during_query", "scheduler_during_query"):
            qualify_case(mode, scratch, fifo)
    finally:
        docker("network", "rm", NETWORK)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
