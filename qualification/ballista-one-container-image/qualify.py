"""Exercise the default entrypoint with a synthetic peer on a Docker internal bridge."""
from contextlib import contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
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


def stop(name):
    pids = processes(name)
    started = time.monotonic()
    docker("kill", "--signal=TERM", name)
    assert docker("wait", name, timeout=6) == "0"
    elapsed = time.monotonic() - started
    assert elapsed < 5, elapsed
    order = [(e["event"], e["role"], e["reason"]) for e in events(name)]
    expected = [("stop", "executor", "term"), ("exited", "executor", None),
                ("stop", "scheduler", "term"), ("exited", "scheduler", None),
                ("exit", "supervisor", "signal")]
    positions = [next(i for i, (event, role, reason) in enumerate(order)
                      if (event, role) == item[:2] and (item[2] is None or reason == item[2]))
                 for item in expected]
    assert positions == sorted(positions), order
    wait(lambda: all(not Path(f"/proc/{pid}").exists() for pid in pids), 2)
    print(json.dumps({"case": "sigterm", "elapsed_ms": round(elapsed * 1000), "reaped_roles": 3}))


def qualify_case(mode, scratch, fifo):
    with container("ballista-stub", STUB, options=(
        "--network-alias", "axon-leaf.internal", "--user", "65532:65532",
        *bind(HERE / "stub.py", "/stub.py"), *bind(scratch / "ipc.json", "/ipc.json"),
    ), args=("python", "-Bu", "/stub.py", "success" if mode in ("early", "death") else mode,
             "/ipc.json")) as peer:
        peer_ip = ip(peer)
        state = lambda: request(peer_ip, 80, "/state")[1]
        wait(state, 8)
        options = ("--read-only", "--tmpfs", "/tmp:rw,nosuid,nodev,noexec,mode=1777,size=64m")
        if mode == "early":
            options += bind(fifo, "/opt/axon/bindings.json")
        with container("ballista-runtime", IMAGE, options=options) as name:
            host = ip(name)
            api = lambda path, method="GET": request(host, 8080, path, method)
            if mode == "early":
                wait(lambda: marker(name, "started", "executor"), 10)
                assert api("/healthz")[0] == 503 and api("/query", "POST")[0] == 503
                assert not marker(name, "ready", "supervisor")
                fd = wait(lambda: os.open(fifo, os.O_WRONLY | os.O_NONBLOCK), 5)
                with os.fdopen(fd, "wb") as stream:
                    stream.write((FIXTURE / "bindings.json").read_bytes())
            wait(lambda: api("/healthz")[0] == 200, 25)
            ready = marker(name, "ready", "supervisor")["elapsed_ms"]
            if mode == "early":
                print(json.dumps({"case": "readiness_gate", "ready_ms": ready, "early_status": 503}))
                stop(name)
                return

            if mode == "success":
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
                for port in (15000, 15001, 15002, 15003):
                    try:
                        with socket.create_connection((host, port), timeout=0.5):
                            raise AssertionError(f"loopback port {port} reachable from host")
                    except OSError:
                        pass
                print(json.dumps({"case": "isolation", "elf_sha256": ELF_SHA,
                                  "uid": 65532, "blocked_ports": [15000, 15001, 15002, 15003]}))

            if mode == "death":
                pids = processes(name)
                executor, = [pid for pid, argv in pids.items() if argv[:2] ==
                             ["/opt/axon/bin/axon-ballista-spike", "executor"]]
                subprocess.run(["sudo", "-n", "kill", "-KILL", str(executor)], check=True, timeout=2)
                assert docker("wait", name, timeout=5) == "1"
                assert marker(name, "exit", "executor", "child_lost")
                wait(lambda: all(not Path(f"/proc/{pid}").exists() for pid in pids), 2)
                print(json.dumps({"case": "executor_death", "reason": "child_lost", "ready_ms": ready}))
                return

            started = time.monotonic()
            assert api("/query", "POST")[0] == 202
            assert api("/query", "POST") == (409, {"reason": "already_started"})

            def terminal():
                status, result = api("/result")
                return (status, result) if status != 202 else None

            status, result = wait(terminal, 17)
            elapsed = time.monotonic() - started
            scans = state()
            assert not scans["secret_seen"], scans
            assert api("/result") == (status, result)
            assert api("/query", "POST")[0] == 409
            assert state() == scans
            if mode == "success":
                expected = json.loads((FIXTURE / "Expected.json").read_bytes())["output"]
                assert status == 200 and json.dumps(result, sort_keys=True) == json.dumps(expected, sort_keys=True)
                assert sorted(scans["partitions"]) == [0, 1], scans
                pid = config["State"]["Pid"]
                cgroup = Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::")
                assert cgroup.startswith("/") and "\n" not in cgroup
                peak = int(subprocess.check_output(
                    ["sudo", "-n", "cat", f"/sys/fs/cgroup{cgroup}/memory.peak"], text=True, timeout=2))
                assert peak > 0
                print(json.dumps({"case": "fixture_result", "result": result, "ready_ms": ready,
                                  "query_ms": round(elapsed * 1000), "peak_memory_bytes": peak,
                                  "scans": scans["partitions"], "reread_scans": 0, "secret_seen": False}))
            else:
                code, reason = (502, "scan_failed") if mode == "fail" else (504, "scan_deadline")
                assert (status, result) == (code, {"reason": reason}), (status, result)
                assert len(scans["partitions"]) == 1 and elapsed < 6, (scans, elapsed)
                assert mode != "hang" or elapsed >= 2.5, elapsed
                print(json.dumps({"case": mode, "status": status, "reason": reason,
                                  "query_ms": round(elapsed * 1000), "scans": 1}))
            stop(name)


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
        for mode in ("early", "success", "fail", "hang", "death"):
            qualify_case(mode, scratch, fifo)
    finally:
        docker("network", "rm", NETWORK)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
