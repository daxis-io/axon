"""Offline synthetic peer. Generate Arrow replies before creating the isolated network."""
from base64 import b64encode
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import time


def generate(expected_file, output):
    import pyarrow as pa

    expected = json.loads(expected_file.read_bytes())
    schema = pa.schema([("region", pa.string()), ("amount_cents", pa.int64())])
    payloads = []
    for partition in expected["partitions"]:
        region, amount = zip(*partition["projected_rows"])
        batch = pa.record_batch([pa.array(region, pa.string()), pa.array(amount, pa.int64())],
                                schema=schema)
        buf = pa.BufferOutputStream()
        with pa.ipc.new_stream(buf, schema) as writer:
            writer.write_batch(batch)
        payloads.append(b64encode(buf.getvalue()).decode("ascii"))
    output.write_text(json.dumps(payloads))


def serve(mode, ipc):
    state = {"partitions": [], "secret_seen": False}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def reply(self, code, data):
            raw = json.dumps(data).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            if self.path == "/state":
                self.reply(200, state)
            else:
                self.reply(404, {})

        def do_POST(self):
            if self.path != "/scan":
                self.reply(404, {})
                return
            if "x-leaf-shared-secret" in self.headers or "authorization" in self.headers:
                state["secret_seen"] = True
                self.reply(400, {})
                return
            length = int(self.headers["Content-Length"])
            assert 0 < length <= 72 * 1024
            request = json.loads(self.rfile.read(length))
            partition = request["files"][0]["row_groups"][0]["index"]
            assert partition in (0, 1)
            state["partitions"].append(partition)
            if mode == "fail":
                self.reply(503, {})
                return
            if mode == "hang":
                time.sleep(30)
                return
            if mode == "slow" and partition == 0:
                time.sleep(6)
            response = {key: request[key] for key in ("contract_version", "query_id", "task_id", "attempt")}
            response["outcome"] = {"Ok": {"ArrowIpc": {"base64": ipc[partition]}}}
            response["metrics"] = {
                "rows_read": 4, "rows_after_dv": 3, "rows_after_filter": 2,
                "bytes_fetched": 0, "row_groups_read": 1, "peak_buffered_bytes": 0,
            }
            self.reply(200, response)

    ThreadingHTTPServer(("0.0.0.0", 80), Handler).serve_forever()


if __name__ == "__main__":
    if sys.argv[1] == "generate":
        generate(*map(Path, sys.argv[2:]))
    else:
        serve(sys.argv[1], json.loads(Path(sys.argv[2]).read_bytes()))
