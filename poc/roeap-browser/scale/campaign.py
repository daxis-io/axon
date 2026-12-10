# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.57.0", "pyarrow==22.0.0"]
# ///
"""Run the scale corpus through the retained #165 and #148 WASM modules in browser workers.

Every rep records its server-side request trace, byte attribution, decoded result verdict and
worker timings. Timing slots hold an advisory host lock and record load and foreign CPU so that
overlap with other workloads is disclosed rather than hidden.
"""

import argparse
import fcntl
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import threading
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from playwright.sync_api import sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parent))
from segment import select_segment  # noqa: E402

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
TABLES = ROOT / ".proof/scale/tables"
PKGS = ROOT / ".proof/scale/pkgs"
HOST_LOCK = Path("/tmp/axon-browser-timing.lock")
LAST_MODIFIED = "Thu, 01 Jan 2026 00:00:00 GMT"

ENGINES = {
    # #165 head 77dedbd: Daxis core null-mask fix + Kernel V2 placement validation.
    "r165": {
        "pkg": "r165-semantic",
        "worker": "worker165.js",
        "wasm": "proof_bg.wasm",
        "sha256": "a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf",
    },
    # #165 c16c13b: the same facade before the Kernel placement change.
    "r165-nullmask": {
        "pkg": "r165-nullmask",
        "worker": "worker165.js",
        "wasm": "proof_bg.wasm",
        "sha256": "bdef7dd78e401e9feb99266d6b17ecf3539e29093b7138c8ebea6537e7ae7f29",
    },
    # #148 8d52f15 shipped module, qualified 54/54 on 2026-12-06.
    "p148": {
        "pkg": "p148",
        "worker": "worker148.js",
        "wasm": "axon_web_wasm_bg.wasm",
        "sha256": "eb40765c8373d5088515f913a3d9e7299cc3878c4fcf0d02a9e69c6f3106c4e5",
    },
}
REPS = {
    "r165": ["cold", "warm", "warm"],
    "r165-nullmask": ["cold", "warm", "warm"],
    "p148": ["cold", "warm-reopen", "warm-reopen", "warm-query"],
}


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def parquet_regions(payload):
    """Byte regions of a Parquet object: magic, column chunks, page indexes, footer."""
    meta = pq.ParquetFile(io.BytesIO(payload)).metadata
    footer_start = len(payload) - 8 - int.from_bytes(payload[-8:-4], "little")
    chunks = []
    for rg in range(meta.num_row_groups):
        for col in range(meta.num_columns):
            c = meta.row_group(rg).column(col)
            start = c.dictionary_page_offset or c.data_page_offset
            if c.dictionary_page_offset is not None:
                start = min(c.dictionary_page_offset, c.data_page_offset)
            chunks.append((start, start + c.total_compressed_size, rg, c.path_in_schema))
    index_start = max(end for _, end, _, _ in chunks)
    return {
        "chunks": chunks,
        "index": (index_start, footer_start),
        "footer": (footer_start, len(payload)),
        "row_groups": meta.num_row_groups,
    }


def attribute(regions, start, stop):
    """Split [start, stop) into footer, page-index, chunk and magic bytes."""
    out = defaultdict(int)
    touched = set()

    def overlap(a, b):
        return max(0, min(stop, b) - max(start, a))

    out["footer"] += overlap(*regions["footer"])
    out["page_index"] += overlap(*regions["index"])
    for a, b, rg, col in regions["chunks"]:
        n = overlap(a, b)
        if n:
            out["column_chunks"] += n
            touched.add((rg, col))
    out["magic"] = (stop - start) - sum(out.values())
    return dict(out), touched


class Corpus:
    def __init__(self, names):
        self.routes, self.tables, self.regions = {}, {}, {}
        for name in names:
            manifest = json.loads((TABLES / name / "fixture-manifest.json").read_text())
            root = TABLES / name / "table"
            for o in manifest["objects"]:
                payload = (root / o["relative_path"]).read_bytes()
                require(sha256(payload) == o["sha256"], o["relative_path"])
                self.routes[f"/tables/{name}/{o['relative_path']}"] = payload
                if o["class"] == "data":
                    self.regions[f"/tables/{name}/{o['relative_path']}"] = parquet_regions(payload)
            self.tables[name] = manifest
            self.publish(name, manifest["objects"])

    def publish(self, prefix, objects):
        slim = [{k: o[k] for k in ("relative_path", "sha256", "size_bytes")} for o in objects]
        self.routes[f"/tables/{prefix}/fixture-manifest.json"] = json.dumps(
            {"objects": slim}, separators=(",", ":")
        ).encode()

    def variant(self, name, version, kind):
        """Return (prefix, objects) for a manifest variant, aliasing the table's objects."""
        objects = self.tables[name]["objects"]
        if kind == "full":
            return name, objects
        objects = select_segment(objects, version)
        prefix = f"{name}--seg{version}"
        for o in self.tables[name]["objects"]:
            self.routes[f"/tables/{prefix}/{o['relative_path']}"] = self.routes[
                f"/tables/{name}/{o['relative_path']}"
            ]
            if o["class"] == "data":
                self.regions[f"/tables/{prefix}/{o['relative_path']}"] = self.regions[
                    f"/tables/{name}/{o['relative_path']}"
                ]
        self.publish(prefix, objects)
        return prefix, objects


def make_server(corpus, traffic, ipc):
    assets = {}
    for engine, spec in ENGINES.items():
        pkg = PKGS / spec["pkg"]
        assets[f"/e/{engine}/worker.js"] = ((HERE / spec["worker"]).read_bytes(), "text/javascript")
        for f in pkg.iterdir():
            mime = "application/wasm" if f.suffix == ".wasm" else "text/javascript"
            if f.suffix in (".wasm", ".js"):
                assets[f"/e/{engine}/pkg/{f.name}"] = (f.read_bytes(), mime)
    assets["/"] = (b"<!doctype html><title>scale</title>", "text/html")

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            ipc[unquote(urlsplit(self.path).path).removeprefix("/__ipc/")] = body
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            t0 = time.time()
            path = unquote(urlsplit(self.path).path)
            if path in assets:
                body, mime = assets[path]
                self.send_response(200)
                self.send_header("Content-Type", mime)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if not path.startswith("/tables/"):
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            data = corpus.routes.get(path)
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
            self.send_response(status)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Last-Modified", LAST_MODIFIED)
            self.send_header("Content-Length", str(len(body)))
            if content_range:
                self.send_header("Content-Range", content_range)
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(body)
            traffic.append(
                {
                    "path": path,
                    "method": self.command,
                    "range": requested,
                    "status": status,
                    "size": size,
                    "start": start,
                    "sent": len(body) if self.command == "GET" else 0,
                    "t0": t0 * 1000,
                    "t1": time.time() * 1000,
                }
            )

        do_HEAD = do_GET

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


def request_class(path):
    rel = path.split("/", 3)[3] if path.count("/") >= 3 else path
    if rel == "fixture-manifest.json":
        return "manifest"
    if rel == "_delta_log/_last_checkpoint":
        return "hint"
    if rel.startswith("_delta_log/_sidecars/"):
        return "sidecar"
    if rel.startswith("_delta_log/"):
        return "checkpoint" if ".checkpoint." in rel else "commit"
    return "data"


def summarize_network(traffic, corpus):
    classes = defaultdict(lambda: {"requests": 0, "bytes": 0, "not_found": 0})
    data_regions = defaultdict(int)
    touched = defaultdict(set)
    ranged = whole = 0
    for r in traffic:
        cls = request_class(r["path"])
        c = classes[cls]
        c["requests"] += 1
        c["bytes"] += r["sent"]
        c["not_found"] += r["status"] == 404
        if cls == "data" and r["sent"]:
            regions = corpus.regions[r["path"]]
            parts, chunks = attribute(regions, r["start"], r["start"] + r["sent"])
            for k, v in parts.items():
                data_regions[k] += v
            touched[r["path"]] |= chunks
            ranged += r["status"] == 206
            whole += r["status"] == 200
    signature = sha256(
        json.dumps(
            sorted(
                [r["path"], r["method"], r["range"] or "", r["status"], r["sent"]] for r in traffic
            )
        ).encode()
    )
    row_groups = {p.rsplit("/", 1)[-1]: sorted({rg for rg, _ in s}) for p, s in touched.items()}
    return {
        "classes": dict(classes),
        "data_regions": dict(data_regions),
        "data_ranged_gets": ranged,
        "data_whole_gets": whole,
        "data_files_touched": len(touched),
        "row_groups_touched": sum(len(v) for v in row_groups.values()),
        "column_chunks_touched": sum(len(s) for s in touched.values()),
        "signature": signature,
    }


def decode(ipc_bytes, query):
    table = pa.ipc.open_stream(ipc_bytes).read_all()
    rows = [list(r.values()) for r in table.to_pylist()]
    require(table.column_names == query["expected_columns"], f"columns {table.column_names}")
    require(rows == query["expected_rows"], f"rows {rows[:3]} != {query['expected_rows'][:3]}")
    return str(table.schema).replace("\n", "; "), table.num_rows


def our_pids():
    out = subprocess.run(
        ["ps", "-A", "-o", "pid=,ppid=,pcpu=,comm="], capture_output=True, text=True
    ).stdout
    procs, children = {}, defaultdict(list)
    for line in out.splitlines():
        pid, ppid, pcpu, comm = line.split(None, 3)
        procs[int(pid)] = (float(pcpu), comm.rsplit("/", 1)[-1])
        children[int(ppid)].append(int(pid))
    ours, stack = set(), [os.getpid()]
    while stack:
        pid = stack.pop()
        ours.add(pid)
        stack += children[pid]
    foreign = sorted(((v[0], v[1]) for p, v in procs.items() if p not in ours), reverse=True)
    return {
        "load": [round(x, 2) for x in os.getloadavg()],
        "ours_cpu": round(sum(procs[p][0] for p in ours if p in procs), 1),
        "foreign_cpu": round(sum(c for c, _ in foreign), 1),
        "foreign_top": [f"{n}:{c:.0f}" for c, n in foreign[:4]],
    }


class HostLock:
    def __init__(self, purpose, timeout):
        self.purpose, self.timeout = purpose, timeout

    def __enter__(self):
        self.fd = os.open(HOST_LOCK, os.O_RDWR | os.O_CREAT, 0o666)
        start = time.time()
        while True:
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError as busy:
                if time.time() - start > self.timeout:
                    raise SystemExit(f"{HOST_LOCK} held for {self.timeout}s") from busy
                time.sleep(1)
        self.waited = round(time.time() - start, 1)
        os.ftruncate(self.fd, 0)
        os.write(self.fd, f"{os.getpid()} {self.purpose} {time.ctime()}\n".encode())
        return self

    def __exit__(self, *exc):
        fcntl.flock(self.fd, fcntl.LOCK_UN)
        os.close(self.fd)


RUN = """async ({engine, key, msg, timeoutMs, fresh}) => {
    window.workers ??= {};
    if (fresh) {
        window.workers[key]?.terminate();
        window.workers[key] = new Worker(`/e/${engine}/worker.js`, {type: 'module'});
    }
    const worker = window.workers[key];
    return await new Promise(resolve => {
        const timer = setTimeout(() => {
            worker.terminate();
            delete window.workers[key];
            resolve({ok: false, error: 'worker timeout', timeout: true});
        }, timeoutMs);
        worker.onmessage = e => { clearTimeout(timer); resolve(e.data); };
        worker.onerror = e => {
            clearTimeout(timer);
            resolve({ok: false, error: e.message || 'worker error'});
        };
        worker.postMessage({...msg, module: window.modules[engine]});
    });
}"""

COMPILE = """async (engine) => {
    window.modules ??= {};
    const response = await fetch(`/e/${engine}/pkg/${WASM[engine]}`);
    const bytes = await response.arrayBuffer();
    const t0 = performance.now();
    window.modules[engine] = await WebAssembly.compile(bytes);
    const ms = performance.now() - t0;
    const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes));
    return {ms, bytes: bytes.byteLength,
            sha256: Array.from(hash, b => b.toString(16).padStart(2, '0')).join('')};
}"""


def timings(engine, result, traffic):
    t = result.get("t", {})
    origin = result.get("time_origin", 0)
    out = {}
    if "init0" in t and "init1" in t:
        out["instantiate_ms"] = t["init1"] - t["init0"]
    if "call0" not in t:
        return out
    call0 = origin + t["call0"]
    logs = [
        r
        for r in traffic
        if request_class(r["path"]) in ("hint", "commit", "checkpoint", "sidecar")
    ]
    data = [r for r in traffic if request_class(r["path"]) == "data"]
    if engine.startswith("r165"):
        if logs:
            out["log_prime_ms"] = max(r["t1"] for r in logs) - call0
        if data:
            out["open_plan_proxy_ms"] = min(r["t0"] for r in data) - call0
        if "first" in t:
            out["first_result_ms"] = t["first"] - t["call0"]
        if "done" in t:
            out["complete_ms"] = t["done"] - t["call0"]
    else:
        if "staged" in t:
            out["stage_ms"] = t["staged"] - t["call0"]
        if "opened" in t:
            out["open_ms"] = t["opened"] - t["call0"]
        if "first" in t:
            out["first_result_ms"] = t["first"] - t["call0"]
        if "done" in t:
            out["complete_ms"] = t["done"] - t["call0"]
            out["query_ms"] = t["done"] - t["query0"]
    return {k: round(v, 1) for k, v in out.items()}


def cases(corpus, families, queries, variants):
    for name, manifest in corpus.tables.items():
        if families and not any(name == f or name.startswith(f + "-") for f in families):
            continue
        for qid, query in manifest["queries"].items():
            if queries and qid not in queries:
                continue
            for kind in variants:
                if kind == "segment":
                    seg = select_segment(manifest["objects"], query["version"])
                    if len(seg) == len(manifest["objects"]):
                        continue
                yield name, qid, query, kind


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--browser", nargs="+", default=["chromium"])
    parser.add_argument("--engine", nargs="+", default=list(ENGINES), choices=list(ENGINES))
    parser.add_argument("--table", nargs="+", help="table names or family prefixes")
    parser.add_argument("--query", nargs="+")
    parser.add_argument("--variant", nargs="+", default=["full", "segment"])
    parser.add_argument("--cold-only", action="store_true", help="one cold rep per case")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--lock-timeout", type=float, default=3600)
    parser.add_argument("--keep-ipc", action="store_true")
    parser.add_argument(
        "--warmup",
        default="m-actions-4",
        help="table run once per engine after compile; recorded as module-cold",
    )
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=False)
    names = sorted(p.name for p in TABLES.iterdir() if (p / "fixture-manifest.json").exists())
    if args.table:
        names = [n for n in names if any(n == f or n.startswith(f + "-") for f in args.table)]
    corpus = Corpus(sorted(set(names) | {args.warmup}))
    for engine in args.engine:
        spec = ENGINES[engine]
        require(sha256((PKGS / spec["pkg"] / spec["wasm"]).read_bytes()) == spec["sha256"], engine)
    traffic, ipc = [], {}
    http = make_server(corpus, traffic, ipc)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    origin = f"http://127.0.0.1:{http.server_port}"
    plan = [c for c in cases(corpus, None, args.query, args.variant) if c[0] in names]
    failures = 0
    (args.out / "ipc").mkdir()
    meta = {
        "argv": sys.argv,
        "origin": origin,
        "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "engines": {e: ENGINES[e] for e in args.engine},
        "cases": len(plan),
        "browsers": [],
    }
    with sync_playwright() as pw, (args.out / "runs.jsonl").open("x") as receipts:
        for name in args.browser:
            with HostLock(f"wasm-read-scale {name}", args.lock_timeout) as lock:
                browser = getattr(pw, name).launch()
                page = browser.new_page()
                page.goto(origin)
                page.evaluate(
                    "w => { window.WASM = w; }", {e: ENGINES[e]["wasm"] for e in args.engine}
                )
                compiled = {}
                for engine in args.engine:
                    compiled[engine] = page.evaluate(
                        COMPILE.replace("WASM[", "window.WASM["), engine
                    )
                    require(compiled[engine]["sha256"] == ENGINES[engine]["sha256"], engine)
                meta["browsers"].append(
                    {
                        "browser": name,
                        "version": browser.version,
                        "lock_wait_s": lock.waited,
                        "compile": compiled,
                    }
                )
                print(name, browser.version, json.dumps(compiled), flush=True)
                schedule = [
                    (args.warmup, "sel", corpus.tables[args.warmup]["queries"]["sel"], "full", True)
                ] + [(*case, False) for case in plan]
                for table, qid, query, kind, warmup in schedule:
                    prefix, objects = corpus.variant(table, query["version"], kind)
                    logs = [
                        {"path": o["relative_path"], "size": o["size_bytes"]}
                        for o in objects
                        if o["class"] != "data"
                    ]
                    for engine in args.engine:
                        # #148 has no Delta-stats file skipping, so phantom adds fail by design;
                        # actions-4, inside its admission limits, records that outcome once.
                        if (
                            engine == "p148"
                            and query["live_phantom_files"]
                            and table != "actions-4"
                        ):
                            continue
                        reps = REPS[engine][:1] if args.cold_only or warmup else REPS[engine]
                        key = f"{engine}:{table}:{qid}:{kind}:{warmup}"
                        for index, rep in enumerate(reps):
                            if warmup:
                                rep = "module-cold"
                            run = f"{name}.{engine}.{table}.{qid}.{kind}.{rep}.{index}"
                            msg = {
                                "run": run,
                                "url": f"{origin}/tables/{prefix}/",
                                "table_uri": f"https://scale.invalid/tables/{prefix}/",
                                "version": query["version"],
                                "manifest": logs,
                                "sql": query["sql"],
                                "reopen": rep == "warm-reopen",
                                "reuse_open": rep == "warm-query",
                            }
                            before = our_pids()
                            traffic.clear()
                            result = page.evaluate(
                                RUN,
                                {
                                    "engine": engine,
                                    "key": key,
                                    "msg": msg,
                                    "timeoutMs": args.timeout * 1000,
                                    "fresh": index == 0,
                                },
                            )
                            time.sleep(0.05)
                            seen = list(traffic)
                            record = {
                                "run": run,
                                "browser": name,
                                "browser_version": browser.version,
                                "engine": engine,
                                "wasm_sha256": ENGINES[engine]["sha256"],
                                "table": table,
                                "query": qid,
                                "variant": kind,
                                "rep": rep,
                                "rep_index": index,
                                "version": query["version"],
                                "manifest_objects": len(objects),
                                "manifest_bytes": sum(o["size_bytes"] for o in objects),
                                "ok": bool(result.get("ok")),
                                "error": result.get("error"),
                                "phase": result.get("phase"),
                                "ipc_sha256": result.get("ipc_sha256"),
                                "ipc_bytes": result.get("ipc_bytes"),
                                "staged_bytes": result.get("staged_bytes"),
                                "wasm_memory_bytes": result.get("wasm_memory_bytes"),
                                "engine_metrics": result.get("metrics"),
                                "timing": timings(engine, result, seen),
                                "network": summarize_network(seen, corpus),
                                "trace": [
                                    [
                                        request_class(r["path"]),
                                        r["path"].split("/", 3)[3],
                                        r["range"],
                                        r["status"],
                                        r["sent"],
                                        round(r["t0"] - seen[0]["t0"], 1),
                                    ]
                                    for r in seen
                                ],
                                "host_before": before,
                                "host_after": our_pids(),
                            }
                            try:
                                if result.get("ok"):
                                    require(result["version"] == query["version"], "version")
                                    if engine.startswith("r165"):
                                        require(
                                            result["provider"].endswith("::next::DeltaScan"),
                                            result["provider"],
                                        )
                                    body = ipc.pop(run)
                                    require(sha256(body) == result["ipc_sha256"], "IPC upload")
                                    record["ipc_schema"], record["rows"] = decode(body, query)
                                    if args.keep_ipc or index == 0:
                                        (args.out / "ipc" / f"{run}.arrow").write_bytes(body)
                                    record["verdict"] = "pass"
                                else:
                                    record["verdict"] = "rejected"
                            except (ValueError, KeyError) as exc:
                                record["verdict"] = "mismatch"
                                record["reason"] = str(exc)
                                failures += 1
                            receipts.write(json.dumps(record, separators=(",", ":")) + "\n")
                            receipts.flush()
                            n = record["network"]["classes"]
                            print(
                                run,
                                record["verdict"],
                                (record["error"] or "")[:160],
                                json.dumps(record["timing"]),
                                {k: (v["requests"], v["bytes"]) for k, v in n.items()},
                                flush=True,
                            )
                            if not record["ok"]:
                                break
                        page.evaluate(
                            "k => { window.workers?.[k]?.terminate(); "
                            "delete window.workers?.[k]; }",
                            key,
                        )
                browser.close()
    meta["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    (args.out / "meta.json").write_text(json.dumps(meta, indent=1) + "\n")
    http.shutdown()
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
