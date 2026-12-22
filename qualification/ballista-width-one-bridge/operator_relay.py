"""One-executor synthetic relay. Run only inside the qualified loopback guest."""
import argparse
import asyncio
from dataclasses import asdict
from http.client import HTTPConnection
import json
from pathlib import Path
from time import monotonic_ns, time_ns

from relay_gate import Denied, Gate, NS, Sample, require
from scheduler_observer import observe, submitted

REQUEST_MAX = 1 << 20
REPLY_MAX = 72 << 10


def clock():
    before = monotonic_ns()
    wall = time_ns()
    return Sample(wall, before, monotonic_ns())


def report(event, **fields):
    print(json.dumps({"event": event, **fields}, separators=(",", ":")), flush=True)


def stage_view(port, job, timeout):
    conn = HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("GET", f"/api/job/{job}/stages")
        result = conn.getresponse()
        if result.status == 404:
            return None
        require(result.status == 200, "scheduler_read_failed")
        body = result.read(REQUEST_MAX + 1)
        require(len(body) <= REQUEST_MAX, "scheduler_reply_too_large")
        return json.loads(body)
    finally:
        conn.close()


def remaining(end_ns):
    seconds = (end_ns - monotonic_ns()) / 1_000_000_000
    require(seconds > 0, "hold_timeout")
    return seconds


async def assignment(gate, scheduler_port, scheduler_log, end_ns, executor=None):
    while True:
        with scheduler_log.open("rb") as handle:
            log = handle.read(REQUEST_MAX + 1)
        require(len(log) <= REQUEST_MAX, "scheduler_log_too_large")
        # Never treat a partial trailing write as an observation.
        lines = log[:log.rfind(b"\n") + 1].decode().splitlines()
        if job := submitted(lines):
            timeout = remaining(end_ns)
            view = await asyncio.wait_for(
                asyncio.to_thread(stage_view, scheduler_port, job, timeout), timeout)
            if view and (found := observe(lines, job, view, gate.seen, executor=executor)):
                return found
        await asyncio.sleep(min(0.005, remaining(end_ns)))


async def read_request(reader):
    header = await reader.readuntil(b"\r\n\r\n")
    lines = header[:-4].split(b"\r\n")
    require(lines[0] == b"POST /scan HTTP/1.1", "wrong_ingress")
    sizes = []
    types = []
    for line in lines[1:]:
        name, sep, value = line.partition(b":")
        require(sep and name and name == name.strip(), "invalid_header")
        name, value = name.lower(), value.strip()
        require(name not in {b"transfer-encoding", b"expect"}, "unsupported_framing")
        if name == b"content-length":
            sizes.append(value)
        if name == b"content-type":
            types.append(value)
    require(types == [b"application/json"], "invalid_content_type")
    require(len(sizes) == 1 and 1 <= len(sizes[0]) <= 7 and sizes[0].isdigit(),
            "invalid_content_length")
    size = int(sizes[0])
    require(0 < size <= REQUEST_MAX, "invalid_content_length")
    return await reader.readexactly(size)


def forward(gate, bridge_port, body, held, pin):
    conn = HTTPConnection("127.0.0.1", bridge_port, timeout=remaining(held + 250 * NS))
    try:
        conn.connect()
        require(not gate.failed, "relay_unavailable")
        stamp = clock()
        gate.check_time(held, pin["expires_at_ms"], stamp)
        wall_end = (pin["expires_at_ms"] - 10_250 - gate.uncertainty_ms) * NS
        write_end = min(held + 250 * NS, stamp.before_ns + wall_end - stamp.wall_ns)
        conn.sock.settimeout(remaining(write_end))
        # Only these newly constructed headers travel to the reviewed bridge.
        conn.request("POST", "/scan", body,
                     {"Content-Type": "application/json", "Connection": "close"})
        finished = clock()
        report("forwarded", held_since_ns=held, clock=asdict(stamp),
               send_finished=asdict(finished), **pin)
        gate.check_time(held, pin["expires_at_ms"], finished)
        conn.sock.settimeout(remaining(held + 11_000 * NS))
        result = conn.getresponse()
        payload = result.read(REPLY_MAX + 1)
        require(len(payload) <= REPLY_MAX, "bridge_reply_too_large")
        return result.status, payload
    finally:
        conn.close()


async def serve(args):
    gate = Gate(args.run_dir, json.loads(args.bindings.read_bytes()),
                args.expires_at_ms, clock(), args.uncertainty_ms)
    active = False

    async def handle(reader, writer):
        nonlocal active
        held = monotonic_ns()
        busy = active
        status, payload = 503, b'{"error":"relay_refused"}'
        try:
            require(not busy and not gate.failed, "relay_unavailable")
            active = True
            end = held + 250 * NS
            report("accepted", held_since_ns=held)
            body = await asyncio.wait_for(read_request(reader), remaining(end))
            found = await assignment(gate, args.scheduler_port, args.scheduler_log, end, args.executor)
            pin = gate.permit(found, body, held, clock)
            if args.executor:
                (args.run_dir / ("hold-" + pin["request_sha256"])).touch(exist_ok=False)
            report("assignment_readback", assignment=asdict(found), **pin)
            status, payload = await asyncio.to_thread(
                forward, gate, args.bridge_port, body, held, pin)
            report("bridge_response", status=status, clock=asdict(clock()), **pin)
            require(status == 200, "bridge_refused_positive")
        except Exception as error:
            gate.failed = True
            report("refused", code=str(error) if type(error) is Denied else type(error).__name__)
            try:
                gate.pointer.unlink(missing_ok=True)
            except OSError:
                report("pointer_revoke_failed")
        finally:
            try:
                writer.write(f"HTTP/1.1 {status} Relay\r\nContent-Type: application/json\r\n"
                             f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
                             .encode() + payload)
                await asyncio.wait_for(writer.drain(), 0.25)
            finally:
                writer.close()
                if not busy:
                    active = False

    server = await asyncio.start_server(handle, "127.0.0.1", 0, limit=8192, backlog=1)
    async with server:
        report("relay_ready", port=server.sockets[0].getsockname()[1],
               checkpoint=asdict(gate.checkpoint), uncertainty_ms=args.uncertainty_ms)
        await server.serve_forever()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("bindings", type=Path)
    parser.add_argument("scheduler_log", type=Path)
    for field in ("scheduler_port", "bridge_port", "expires_at_ms", "uncertainty_ms"):
        parser.add_argument(field, type=int)
    parser.add_argument("--executor", choices=("ax-e1", "ax-e2"))
    asyncio.run(serve(parser.parse_args()))
