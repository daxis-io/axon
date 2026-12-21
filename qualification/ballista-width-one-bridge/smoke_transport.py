"""Local TCP wiring check with synthetic scheduler and bridge stand-ins."""
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import time

from relay_gate import TABLE, OUTPUT, canonical, sha256
from test_observer import JOB, events, scan, stage

HERE = Path(__file__).resolve().parent
BINDINGS = HERE / "setup/bindings.json"


def server(on_request):
    class Handler(BaseHTTPRequestHandler):
        do_GET = do_POST = on_request
        def log_message(self, *_):
            pass
        def reply(self, value):
            raw = canonical(value)
            self.send_response(200)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd, thread


def trial(good):
    calls = []
    view = {}
    with TemporaryDirectory() as temp:
        root = Path(temp)
        log = root / "scheduler.log"
        log.touch()

        def schedule(handler):
            assert handler.path == f"/api/job/{JOB}/stages"
            handler.reply(view)

        def bridge(handler):
            assert handler.path == "/scan" and handler.headers.get("x-leaf-shared-secret") is None
            raw = handler.rfile.read(int(handler.headers["Content-Length"]))
            digest = (root / "assignment.sha256").read_text().strip()
            assignment = (root / f"{digest}.json").read_bytes()
            assert sha256(assignment).hexdigest() == digest
            record, body = json.loads(assignment), json.loads(raw)
            assert record["table_root"] == TABLE and record["output_root"] == OUTPUT
            assert record["query_id"] == body["query_id"]
            assert [(t["task_id"], t["attempt"]) for t in record["tasks"]] == [(body["task_id"], body["attempt"])]
            calls.append((raw, record["tasks"][0]["partition"]))
            handler.reply({"synthetic": True})

        sched, sched_thread = server(schedule)
        leaf, leaf_thread = server(bridge)
        child = None
        try:
            child = subprocess.Popen([sys.executable, "-B", str(HERE / "operator_relay.py"),
                                      str(root), str(BINDINGS), str(log),
                                      str(sched.server_port), str(leaf.server_port),
                                      str(time.time_ns() // 1_000_000 + 20_000), "5"],
                                     stdout=subprocess.PIPE, text=True)
            ready = json.loads(child.stdout.readline())
            assert ready["event"] == "relay_ready"
            templates = json.loads(BINDINGS.read_bytes())
            observed = []
            lines = [f"Job submitted: [{JOB}]"]
            for part, task in enumerate((17, 29) if good else (17,)):
                current = scan(task, part)
                current["scheduled_time"] = time.time_ns() // 1_000_000
                lines.extend(events(task))
                view.update(stage(*observed, current))
                log.write_text("\n".join(lines) + "\n")
                raw = canonical(dict(templates[part], query_id=JOB, task_id=f"p{part}-s1-0-t{task}",
                                     attempt=0 if good else 1))
                client = HTTPConnection("127.0.0.1", ready["port"], timeout=2)
                try:
                    client.request("POST", "/scan", raw,
                                   {"Content-Type":"application/json", "x-leaf-shared-secret":"fixture"})
                    response = client.getresponse()
                    status = response.status
                    body = json.loads(response.read())
                finally:
                    client.close()
                assert status == (200 if good else 503), body
                if good:
                    assert body == {"synthetic": True} and calls[-1] == (raw, part)
                    observed.append(dict(current, status="Successful"))
                else:
                    assert not calls and not (root / "assignment.sha256").exists()
        finally:
            if child is not None:
                child.terminate()
                out, _ = child.communicate(timeout=3)
                print(out, end="")
            for httpd, thread in ((sched, sched_thread), (leaf, leaf_thread)):
                httpd.shutdown()
                httpd.server_close()
                thread.join(timeout=2)
                assert not thread.is_alive()
        assert len(calls) == (2 if good else 0)


if __name__ == "__main__":
    trial(True)
    trial(False)
    print("PASS: two independent stand-in scans, zero forwarding for mismatched attempt, teardown")
