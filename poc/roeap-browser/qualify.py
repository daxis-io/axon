# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.57.0", "pyarrow==22.0.0"]
# ///
"""Run the pinned #148 oracles against the linked Rust module in real workers."""

import argparse
import hashlib
import json
import re
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pyarrow as pa
from playwright.sync_api import sync_playwright

HERE = Path(__file__).resolve().parent
PROOF = HERE.parents[1] / ".proof"
FIXTURE_REV = "8d52f15dfd303e1dec500afc5fd4d3cc29d414e2"
FIXTURES = PROOF / "apps/axon-web/tests/fixtures"


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load_inputs():
    routes, cases, controls = {}, [], []
    files = FIXTURES.glob("canonical-checkpoint-*/independent-oracle.json")
    for oracle in sorted(files, key=lambda p: ("malformed" in p.parent.name, str(p))):
        root = oracle.parent
        manifest_path = root / "fixture-manifest.json"
        manifest = json.loads(
            subprocess.check_output(
                ["git", "show", f"{FIXTURE_REV}:{manifest_path.relative_to(PROOF)}"],
                cwd=HERE,
            )
        )
        require(sha256(oracle.read_bytes()) == manifest["oracle_sha256"], str(oracle))
        data = json.loads(oracle.read_bytes())
        prefix = f"/tables/{root.name}/"
        logs = []
        for obj in manifest["objects"]:
            path = obj["relative_path"]
            payload = (root / "table" / path).read_bytes()
            require(len(payload) == obj["size_bytes"] and sha256(payload) == obj["sha256"], path)
            routes[prefix + path] = payload
            if path.startswith("_delta_log/"):
                logs.append({"path": path, "size": len(payload)})
        for case in data["cases"]:
            cases.append((case, prefix, logs, data.get("schema"), manifest["oracle_sha256"]))
        latest = next(
            (c for c in data["cases"] if c.get("sql") and c["selection"] == "Latest"), None
        )
        if not latest:
            continue
        if "multi-sidecar" in root.name:
            required = [m["path"] for m in logs if "/_sidecars/" in m["path"]][-1]
        elif root.name.endswith("sidecar-tail") or root.name == "canonical-checkpoint-tail":
            required = "_delta_log/00000000000000000006.json"
        else:
            required = [
                m["path"] for m in logs if ".checkpoint." in m["path"] or "/_sidecars/" in m["path"]
            ][-1]
        for mutation in ("missing", "corrupt"):
            variant = f"/tables/{root.name}-{mutation}/"
            variant_logs = list(logs)
            for obj in manifest["objects"]:
                path = obj["relative_path"]
                body = routes[prefix + path]
                if path == required:
                    if mutation == "missing":
                        variant_logs = [m for m in logs if m["path"] != path]
                        continue
                    body = bytearray(body)
                    body[-1 if path.endswith(".parquet") else 0] ^= 0xFF
                    body = bytes(body)
                routes[variant + path] = body
            control = {
                **latest,
                "id": f"{root.name}-{mutation}",
                "expected_terminal": mutation,
                "changed_object": required,
            }
            controls.append((control, variant, variant_logs, None, manifest["oracle_sha256"]))
    require(len(cases) == 32, f"unexpected oracle corpus: {len(cases)}")
    return routes, cases + controls


def server(routes, requests, pkg, *, brotli=None, worker=None):
    if worker is None:
        worker = (HERE / "worker.js").read_bytes()
    assets = {
        "/": (b"<!doctype html>", "text/html"),
        "/worker.js": (worker, "text/javascript"),
        "/pkg/proof.js": ((pkg / "proof.js").read_bytes(), "text/javascript"),
        "/pkg/proof_bg.wasm": (
            (brotli or pkg / "proof_bg.wasm").read_bytes(), "application/wasm"
        ),
    }

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = unquote(urlsplit(self.path).path)
            if path in assets:
                body, mime = assets[path]
                self.send_response(200)
                if brotli and path == "/pkg/proof_bg.wasm":
                    self.send_header("Content-Encoding", "br")
                self.send_header("Content-Type", mime)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            data = routes.get(path)
            size = len(data) if data is not None else 0
            status, start, stop = (200 if data is not None else 404), 0, size
            requested = self.headers.get("Range")
            if requested and data is not None:
                match = re.fullmatch(r"bytes=(\d*)-(\d*)", requested)
                if match and any(match.groups()):
                    lo, hi = match.groups()
                    start = int(lo) if lo else max(0, size - int(hi))
                    stop = min(size, int(hi) + 1) if lo and hi else size
                status = 206 if match and any(match.groups()) and start < stop else 416
            body = data[start:stop] if status in (200, 206) else b""
            content_range = f"bytes {start}-{stop - 1}/{size}" if status == 206 else None
            requests.append(
                {
                    "path": path,
                    "method": self.command,
                    "range": requested,
                    "status": status,
                    "size": size,
                    "sent": len(body) if self.command == "GET" else 0,
                    "content_range": content_range,
                }
            )
            self.send_response(status)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            if content_range:
                self.send_header("Content-Range", content_range)
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(body)

        do_HEAD = do_GET

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


RUN = """args => new Promise(resolve => {
    const worker = new Worker('/worker.js', {type:'module'});
    const done = result => { clearTimeout(timer); worker.terminate(); resolve(result); };
    const timer = setTimeout(() => done({error:'worker timeout'}), 30000);
    worker.onmessage = e => done(e.data);
    worker.onerror = e => done({error: e.message || 'worker error'});
    worker.postMessage({ ...args, module: window.proofModule });
})"""


def check(result, case, schema, traffic, out, mode):
    if mode == "bare":
        require("Unknown scheme: http" in result.get("error", ""), str(result))
        require(not traffic, "bare URL unexpectedly reached object storage")
        return
    table = None
    if "ipc" in result:
        ipc = bytes(result.pop("ipc"))
        out.write_bytes(ipc)
        result["ipc_sha256"] = sha256(ipc)
        table = pa.ipc.open_stream(ipc).read_all()
        result["ipc_schema"] = str(table.schema)
        result["rows"] = [
            [str(row[col]) for col in table.column_names] for row in table.to_pylist()
        ]
    if case.get("expected_terminal"):
        error = result.get("error", "")
        require(
            error.startswith("Error:") and result.get("rust_call"),
            f"expected Delta rejection, got {error or 'query success'}",
        )
        rejected_at_open = (
            result["rust_call"] == "WasmDeltaTable.open"
            if mode == "stock"
            else error.startswith(("Error: open:", "Error: prime:"))
        )
        if case["expected_terminal"] == "corrupt":
            require(
                any(
                    r["path"].endswith("/" + case["changed_object"]) and r["sent"] for r in traffic
                ),
                "corrupt object was never fetched",
            )
        else:
            require(rejected_at_open, f"open succeeded before rejection: {error}")
        if case["expected_terminal"] == "execution_failed":
            require(re.search(r"sidecar|inline|checkpoint.*action", error, re.IGNORECASE), error)
            if mode == "registered":
                require(error.startswith("Error: open:"), f"expected facade open error: {error}")
                require("inline" in error.lower() and "sidecar" in error.lower(), error)
                require(table is None, "malformed checkpoint returned IPC")
                require(
                    all("/_delta_log/" in r["path"] for r in traffic),
                    "malformed checkpoint reached a data object",
                )
        require(any(r["method"] == "GET" for r in traffic), "no fixture requests")
        return
    require("error" not in result, result.get("error", ""))
    require(result["version"] == case["version"], f"version {result['version']}")
    if mode == "registered":
        require(
            result["provider"].endswith("::next::DeltaScan"), f"wrong provider {result['provider']}"
        )
    require(table is not None, "no IPC stream")
    require(table.column_names == case["expected_columns"], str(table.schema))
    fields = result["schema"]["fields"]
    logical = case.get("logical_schema") or [[f["name"], f["type"]] for f in schema]
    canonical = {"long": "int64", "integer": "int32", "string_view": "string"}

    def normalize(t):
        return canonical.get(t, t)

    expected = [(name, normalize(t)) for name, t in logical]
    require([(f["name"], normalize(f["type"])) for f in fields] == expected, str(fields))
    if schema:
        require([f["nullable"] for f in fields] == [f["nullable"] for f in schema], str(fields))
        require(
            [f.nullable for f in table.schema] == [f["nullable"] for f in schema], str(table.schema)
        )
    ipc_types = [
        (f.name, normalize(str(f.type.value_type if pa.types.is_dictionary(f.type) else f.type)))
        for f in table.schema
    ]
    require(ipc_types == expected, str(table.schema))
    require(result["rows"] == case["expected_rows"], str(result["rows"]))
    data = [r for r in traffic if "/_delta_log/" not in r["path"] and r["method"] == "GET"]
    require(data and all(r["status"] == 206 and r["range"] for r in data), f"data GETs {data}")
    require(all(0 < r["sent"] < r["size"] for r in data), f"expected strict data subranges: {data}")
    require(
        any(".checkpoint." in r["path"] and r["sent"] for r in traffic), "no checkpoint transfer"
    )
    log_gets = {
        r["path"].rsplit("/", 1)[-1]
        for r in traffic
        if "/_delta_log/" in r["path"] and r["status"] == 200 and r["sent"]
    }
    checkpoint_versions = [int(p[:20]) for p in log_gets if ".checkpoint." in p]
    checkpoint = max(v for v in checkpoint_versions if v <= case["version"])
    for v in range(checkpoint + 1, case["version"] + 1):
        require(f"{v:020}.json" in log_gets, f"missing HTTP commit {v}")
    result["checkpoint_version"] = checkpoint


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["stock", "bare", "registered"], required=True)
    parser.add_argument("--browser", nargs="+", default=["chromium", "firefox", "webkit"])
    parser.add_argument("--case", help="run only the matching oracle id")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pkg", type=Path)
    parser.add_argument(
        "--brotli", type=Path, help="serve this compressed WASM with Content-Encoding: br"
    )
    args = parser.parse_args()
    args.pkg = args.pkg or PROOF / ("pkg-stock" if args.mode == "stock" else "pkg")
    args.out.mkdir(parents=True, exist_ok=False)
    routes, cases = load_inputs()
    traffic = []
    worker = (HERE / "worker.js").read_bytes()
    worker_sha = sha256(worker)
    http = server(routes, traffic, args.pkg, brotli=args.brotli, worker=worker)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    origin = f"http://127.0.0.1:{http.server_port}"
    failures = 0
    with sync_playwright() as pw, (args.out / "cases.jsonl").open("x") as receipts:
        for name in args.browser:
            browser = getattr(pw, name).launch()
            page = browser.new_page()
            page.goto(origin)
            digest = page.evaluate("""async () => {
                const response = await fetch('/pkg/proof_bg.wasm');
                const bytes = await response.arrayBuffer();
                window.proofModule = await WebAssembly.compile(bytes);
                const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes));
                return Array.from(hash, b => b.toString(16).padStart(2,'0')).join('');
            }""")
            require(
                digest == sha256((args.pkg / "proof_bg.wasm").read_bytes()), "served WASM digest"
            )
            transfer = {}
            if args.brotli:
                transfer = page.evaluate("""() => {
                    const [entry] = performance.getEntriesByName(new URL('/pkg/proof_bg.wasm', location).href);
                    return {encoded: entry.encodedBodySize, decoded: entry.decodedBodySize};
                }""")
                require(
                    transfer == {
                        "encoded": args.brotli.stat().st_size,
                        "decoded": (args.pkg / "proof_bg.wasm").stat().st_size,
                    },
                    f"browser WASM body sizes: {transfer}",
                )
            console = []
            page.on(
                "console",
                lambda msg, console=console: (
                    console.append(msg.text) if msg.type == "error" else None
                ),
            )
            healthy = set()
            for case, prefix, manifest, schema, oracle_sha in cases:
                key = case.get("id", "malformed-inline")
                if args.case and key != args.case:
                    continue
                if args.mode == "bare" and key != "checkpoint-tail-version-6":
                    continue
                traffic.clear()
                console.clear()
                version = case.get("version") if case["selection"] == "Version" else None
                result = page.evaluate(
                    RUN,
                    {
                        "mode": args.mode,
                        "url": origin + prefix,
                        "version": version,
                        "manifest": manifest,
                        "sql": case.get("sql", "SELECT * FROM fixture"),
                    },
                )
                record = {
                    "browser": name,
                    "browser_version": browser.version,
                    "case": key,
                    "mode": args.mode,
                    "fixture": prefix,
                    "oracle_sha256": oracle_sha,
                    "wasm_sha256": digest,
                    "worker_sha256": worker_sha,
                    **({"wasm_body_bytes": transfer} if transfer else {}),
                    "result": result,
                    "network": list(traffic),
                    "console": list(console),
                    "changed_object": case.get("changed_object"),
                }
                try:
                    check(
                        result, case, schema, traffic, args.out / f"{name}-{key}.arrow", args.mode
                    )
                    if case.get("expected_terminal"):
                        positive = (
                            prefix.removesuffix("/")
                            .removesuffix("-missing")
                            .removesuffix("-corrupt")
                        )
                        positive = positive.replace("v2-malformed-inline", "v2-sidecar") + "/"
                        require(
                            positive in healthy, f"pristine fixture control required: {positive}"
                        )
                    elif case["selection"] == "Latest":
                        healthy.add(prefix)
                    record["status"] = "pass"
                except (ValueError, KeyError, TypeError) as exc:
                    result.pop("ipc", None)
                    record.update(status="fail", reason=str(exc))
                    failures += 1
                receipts.write(json.dumps(record, separators=(",", ":")) + "\n")
                receipts.flush()
                print(name, key, record["status"], record.get("reason", "")[:240], flush=True)
            browser.close()
    http.shutdown()
    require((args.out / "cases.jsonl").stat().st_size, "zero selected cases")
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
